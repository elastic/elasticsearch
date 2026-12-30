/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.Encoding;
import org.apache.parquet.format.PageLocation;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.HeapFootprint;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Tests for {@link ColumnChunkPrefetcher}: byte range computation, parallel dispatch,
 * and async prefetch with failure handling.
 */
public class ColumnChunkPrefetcherTests extends ESTestCase {

    private CircuitBreaker breaker;

    @Before
    public void initAllocator() {
        breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(16));
    }

    @After
    public void assertNoOutstandingMemory() {
        assertEquals("circuit breaker still holds bytes at teardown", 0L, breaker.getUsed());
    }

    public void testComputeColumnChunkRangesAllColumns() {
        BlockMetaData block = createBlockWithColumns(
            new ColMeta("col_a", 100, 500),
            new ColMeta("col_b", 700, 300),
            new ColMeta("col_c", 1100, 200)
        );

        List<CoalescedRangeReader.ByteRange> ranges = ColumnChunkPrefetcher.computeColumnChunkRanges(block, null);

        assertThat(ranges.size(), equalTo(3));
        assertThat(ranges.get(0), equalTo(new CoalescedRangeReader.ByteRange(100, 500)));
        assertThat(ranges.get(1), equalTo(new CoalescedRangeReader.ByteRange(700, 300)));
        assertThat(ranges.get(2), equalTo(new CoalescedRangeReader.ByteRange(1100, 200)));
    }

    public void testComputeColumnChunkRangesWithProjection() {
        BlockMetaData block = createBlockWithColumns(
            new ColMeta("col_a", 100, 500),
            new ColMeta("col_b", 700, 300),
            new ColMeta("col_c", 1100, 200)
        );

        List<CoalescedRangeReader.ByteRange> ranges = ColumnChunkPrefetcher.computeColumnChunkRanges(block, Set.of("col_a", "col_c"));

        assertThat(ranges.size(), equalTo(2));
        assertThat(ranges.get(0), equalTo(new CoalescedRangeReader.ByteRange(100, 500)));
        assertThat(ranges.get(1), equalTo(new CoalescedRangeReader.ByteRange(1100, 200)));
    }

    public void testComputeColumnChunkRangesEmptyProjection() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("col_a", 100, 500));

        List<CoalescedRangeReader.ByteRange> ranges = ColumnChunkPrefetcher.computeColumnChunkRanges(block, Set.of("nonexistent"));

        assertThat(ranges.size(), equalTo(0));
    }

    public void testFetchSyncReturnsCorrectDataAndReleasesCharge() {
        byte[] fileData = new byte[2000];
        for (int i = 0; i < fileData.length; i++) {
            fileData[i] = (byte) (i & 0xFF);
        }

        StorageObject storage = createStorageObject(fileData);
        BlockMetaData block = createBlockWithColumns(new ColMeta("col_a", 100, 50), new ColMeta("col_b", 200, 60));

        ColumnChunkPrefetcher.PrefetchedChunks prefetched = ColumnChunkPrefetcher.fetchSync(storage, block, null, breaker);
        try {
            // col_a and col_b coalesce into one 160-byte read [100, 260)
            assertEquals(HeapFootprint.byteArrayBytes(160), breaker.getUsed());
            NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> result = prefetched.chunks();
            assertEquals(1, result.size());

            ColumnChunkPrefetcher.PrefetchedChunk chunkA = result.get(100L);
            assertThat(chunkA, notNullValue());
            assertThat(chunkA.covers(100, 50), equalTo(true));
            assertThat(chunkA.covers(200, 60), equalTo(true));
            byte[] expected = new byte[50];
            System.arraycopy(fileData, 100, expected, 0, 50);
            byte[] actual = new byte[50];
            chunkA.data().duplicate().get(actual);
            assertArrayEquals(expected, actual);
        } finally {
            prefetched.release().close();
        }
        assertEquals(0L, breaker.getUsed());
    }

    public void testPrefetchAsyncReturnsCorrectData() throws Exception {
        byte[] fileData = new byte[1000];
        for (int i = 0; i < fileData.length; i++) {
            fileData[i] = (byte) (i & 0xFF);
        }

        StorageObject storage = createStorageObject(fileData);
        BlockMetaData block = createBlockWithColumns(new ColMeta("col_x", 50, 100));

        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future = ColumnChunkPrefetcher.prefetchAsync(
            storage,
            block,
            null,
            breaker
        );

        ColumnChunkPrefetcher.PrefetchedChunks prefetched = future.get();
        try {
            assertThat(prefetched.chunks().isEmpty(), equalTo(false));
        } finally {
            prefetched.release().close();
        }
    }

    /**
     * Heap buffers from {@code readBytesAsync} stay heap. Production factories already allocate
     * heap; this stub forces a wrapped {@code byte[]} so the prefetcher cannot accidentally
     * promote back to direct.
     */
    public void testPrefetchKeepsHeapBuffer() throws Exception {
        byte[] fileData = new byte[1000];
        for (int i = 0; i < fileData.length; i++) {
            fileData[i] = (byte) (i & 0xFF);
        }

        StorageObject storage = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(fileData);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = (int) position;
                int len = (int) Math.min(length, fileData.length - position);
                return new ByteArrayInputStream(fileData, pos, len);
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                executor.execute(() -> {
                    int pos = (int) position;
                    int len = (int) Math.min(length, fileData.length - position);
                    byte[] copy = new byte[len];
                    System.arraycopy(fileData, pos, copy, 0, len);
                    // Intentionally heap-backed: ColumnChunkPrefetcher must not promote this to direct.
                    listener.onResponse(new DirectReadBuffer(ByteBuffer.wrap(copy), () -> {}));
                });
            }

            @Override
            public long length() {
                return fileData.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("test://heap.parquet");
            }
        };

        BlockMetaData block = createBlockWithColumns(new ColMeta("col_a", 100, 50));

        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future = ColumnChunkPrefetcher.prefetchAsync(
            storage,
            block,
            null,
            breaker
        );

        ColumnChunkPrefetcher.PrefetchedChunks prefetched = future.get();
        try {
            NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> result = prefetched.chunks();
            ColumnChunkPrefetcher.PrefetchedChunk chunk = result.get(100L);
            assertThat(chunk, notNullValue());
            assertFalse("PrefetchedChunk must stay heap", chunk.data().isDirect());

            byte[] expected = new byte[50];
            System.arraycopy(fileData, 100, expected, 0, 50);
            byte[] actual = new byte[50];
            chunk.data().duplicate().get(actual);
            assertArrayEquals(expected, actual);
        } finally {
            prefetched.release().close();
        }
    }

    public void testPrefetchConcurrentReadCalls() throws Exception {
        AtomicInteger concurrentReads = new AtomicInteger(0);
        AtomicInteger maxConcurrent = new AtomicInteger(0);

        byte[] fileData = new byte[10000];
        StorageObject storage = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(fileData);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = (int) position;
                int len = (int) Math.min(length, fileData.length - position);
                return new ByteArrayInputStream(fileData, pos, len);
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                int current = concurrentReads.incrementAndGet();
                maxConcurrent.updateAndGet(m -> Math.max(m, current));
                executor.execute(() -> {
                    try (InputStream stream = newStream(position, length)) {
                        byte[] bytes = stream.readAllBytes();
                        listener.onResponse(new DirectReadBuffer(ByteBuffer.wrap(bytes), () -> {}));
                    } catch (Exception e) {
                        listener.onFailure(e);
                    } finally {
                        concurrentReads.decrementAndGet();
                    }
                });
            }

            @Override
            public long length() {
                return fileData.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("test://concurrent.parquet");
            }
        };

        BlockMetaData block = createBlockWithColumns(new ColMeta("a", 100, 500), new ColMeta("b", 2000, 500), new ColMeta("c", 5000, 500));

        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future = ColumnChunkPrefetcher.prefetchAsync(
            storage,
            block,
            null,
            breaker
        );

        ColumnChunkPrefetcher.PrefetchedChunks prefetched = future.get();
        try {
            assertThat(prefetched.chunks().isEmpty(), equalTo(false));
        } finally {
            prefetched.release().close();
        }
    }

    public void testPrefetchFailureCompletesExceptionally() {
        StorageObject failingStorage = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() throws IOException {
                throw new IOException("Simulated failure");
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                throw new IOException("Simulated failure");
            }

            @Override
            public long length() {
                return 10000;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("test://failing.parquet");
            }
        };

        BlockMetaData block = createBlockWithColumns(new ColMeta("col", 100, 500));

        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future = ColumnChunkPrefetcher.prefetchAsync(
            failingStorage,
            block,
            null,
            breaker
        );

        assertTrue(future.isCompletedExceptionally());
    }

    /**
     * Cancelling the prefetch wrapper future must cancel the in-flight backend GET, not leave
     * it running until the object-store response arrives.
     */
    public void testPrefetchCancelCancelsBackendRead() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Void> backendGet = new CompletableFuture<>();
        StorageObject storage = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(new byte[1000]);
            }

            @Override
            public InputStream newStream(long position, long length) {
                return new ByteArrayInputStream(new byte[(int) length]);
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                started.countDown();
                backendGet.whenComplete((ignored, error) -> {
                    if (backendGet.isCancelled() || error instanceof CancellationException) {
                        listener.onFailure(new CancellationException("backend GET cancelled"));
                        return;
                    }
                    listener.onFailure(new IOException("backend GET completed without cancel"));
                });
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                readBytesAsync(position, length, factory, executor, listener);
                return () -> backendGet.cancel(true);
            }

            @Override
            public long length() {
                return 1000;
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
            public StoragePath path() {
                return StoragePath.of("test://cancel.parquet");
            }
        };

        BlockMetaData block = createBlockWithColumns(new ColMeta("col", 100, 500));
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future = ColumnChunkPrefetcher.prefetchAsync(
            storage,
            block,
            null,
            breaker
        );
        assertTrue("backend GET must start", started.await(10, TimeUnit.SECONDS));
        assertTrue(future.cancel(true));
        assertTrue("cancelling the prefetch wrapper must cancel the backend GET, not only the wrapper future", backendGet.isCancelled());
    }

    public void testFetchSyncIoFailureIsClient400() {
        IOException injected = new IOException("injected storage read failure");
        BlockMetaData block = createBlockWithColumns(new ColMeta("id", 100, 50));

        RuntimeException exception = expectThrows(
            RuntimeException.class,
            () -> ColumnChunkPrefetcher.fetchSync(throwingOnRead(injected), block, Set.of("id"), breaker)
        );

        assertThat(exception, instanceOf(ExternalClientException.class));
        assertFalse(exception instanceof IllegalArgumentException);
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(ExternalFailures.classify(exception)));
        assertNull("the IO failure must not be chained to prevent caused_by leaks", exception.getCause());
    }

    public void testFetchSyncExternalUnavailableStays503() {
        ExternalUnavailableException injected = new ExternalUnavailableException(
            Condition.STORE_UNAVAILABLE,
            StoragePath.NONE,
            "",
            "",
            false,
            0L,
            new IOException("pool")
        );
        BlockMetaData block = createBlockWithColumns(new ColMeta("id", 100, 50));

        ExternalUnavailableException exception = expectThrows(
            ExternalUnavailableException.class,
            () -> ColumnChunkPrefetcher.fetchSync(throwingOnRead(injected), block, Set.of("id"), breaker)
        );

        assertSame(injected, exception);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(exception));
    }

    public void testFetchSyncCircuitBreakingExceptionPassesThrough() {
        LimitedBreaker tightBreaker = new LimitedBreaker("tight", ByteSizeValue.ofBytes(1));
        BlockMetaData block = createBlockWithColumns(new ColMeta("id", 100, 50));

        expectThrows(
            CircuitBreakingException.class,
            () -> ColumnChunkPrefetcher.fetchSync(createStorageObject(new byte[200]), block, Set.of("id"), tightBreaker)
        );
        assertEquals(0L, tightBreaker.getUsed());
    }

    public void testFetchSyncShortReadReleasesCharge() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("id", 100, 50));

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> ColumnChunkPrefetcher.fetchSync(createStorageObject(new byte[110]), block, Set.of("id"), breaker)
        );

        assertThat(exception.getMessage(), containsString("Short read"));
        assertEquals(0L, breaker.getUsed());
    }

    public void testFetchSyncFillsAcrossShortReads() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("id", 100, 50));
        AtomicInteger reads = new AtomicInteger();
        StorageObject shortReads = new TestStorageObject() {
            @Override
            public int readBytes(long position, ByteBuffer target) {
                int read = Math.min(7, target.remaining());
                for (int i = 0; i < read; i++) {
                    target.put((byte) ((position + i) & 0xFF));
                }
                reads.incrementAndGet();
                return read;
            }
        };

        ColumnChunkPrefetcher.PrefetchedChunks fetched = ColumnChunkPrefetcher.fetchSync(shortReads, block, Set.of("id"), breaker);
        try {
            assertTrue(reads.get() > 1);
            ByteBuffer data = fetched.chunks().get(100L).data().duplicate();
            assertEquals(50, data.remaining());
            for (int i = 0; i < data.remaining(); i++) {
                assertEquals((byte) ((100 + i) & 0xFF), data.get(i));
            }
        } finally {
            fetched.release().close();
        }
    }

    public void testFetchSyncRejectsZeroProgressAndReleasesCharge() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("id", 100, 50));
        StorageObject zeroProgress = new TestStorageObject() {
            @Override
            public int readBytes(long position, ByteBuffer target) {
                return 0;
            }
        };

        RuntimeException exception = expectThrows(
            RuntimeException.class,
            () -> ColumnChunkPrefetcher.fetchSync(zeroProgress, block, Set.of("id"), breaker)
        );

        assertThat(exception, instanceOf(ExternalClientException.class));
        assertThat(exception.getMessage(), containsString("Read made no progress"));
        assertEquals(0L, breaker.getUsed());
    }

    public void testFetchSyncRejectsOversizedWholeChunkWithColumnName() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("huge", 100, (long) Integer.MAX_VALUE + 1));

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> ColumnChunkPrefetcher.fetchSync(new TestStorageObject(), block, Set.of("huge"), breaker)
        );

        assertThat(exception.getMessage(), containsString("column [huge]"));
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(ExternalFailures.classify(exception)));
    }

    public void testFilteredFetchSyncRejectsOversizedChunkWithoutOffsetIndex() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("huge", 100, (long) Integer.MAX_VALUE + 1));
        try (PreloadedRowGroupMetadata metadata = PreloadedRowGroupMetadata.empty()) {
            IllegalArgumentException exception = expectThrows(
                IllegalArgumentException.class,
                () -> ColumnChunkPrefetcher.fetchSync(
                    new TestStorageObject(),
                    block,
                    Set.of("huge"),
                    RowRanges.of(0, 1, block.getRowCount()),
                    metadata,
                    0,
                    block.getRowCount(),
                    breaker
                )
            );

            assertThat(exception.getMessage(), containsString("column [huge]"));
            assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(ExternalFailures.classify(exception)));
        }
    }

    public void testFilteredFetchSyncAcceptsSelectiveReadFromOversizedChunk() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("huge", 100, (long) Integer.MAX_VALUE + 1));
        ColumnChunkMetaData column = block.getColumns().getFirst();
        OffsetIndex offsetIndex = ParquetMetadataConverter.fromParquetOffsetIndex(
            new org.apache.parquet.format.OffsetIndex(List.of(new PageLocation(1000, 32, 0)))
        );
        var schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("huge").named("test");
        try (
            PreloadedRowGroupMetadata metadata = new PreloadedRowGroupMetadata(
                Map.of(),
                Map.of(PreloadedRowGroupMetadata.key(0, column), offsetIndex),
                schema
            )
        ) {
            ColumnChunkPrefetcher.PrefetchedChunks fetched = ColumnChunkPrefetcher.fetchSync(
                new TestStorageObject(),
                block,
                Set.of("huge"),
                RowRanges.of(0, 1, block.getRowCount()),
                metadata,
                0,
                block.getRowCount(),
                breaker
            );
            try {
                assertEquals(1, fetched.chunks().size());
                assertNotNull(fetched.chunks().get(1000L));
                assertEquals(HeapFootprint.byteArrayBytes(32), breaker.getUsed());
            } finally {
                fetched.release().close();
            }
        }
    }

    public void testComputePrefetchBytesAllColumns() {
        // All three ranges merge into [100, 1300) since gaps (100, 100) are within 512KB coalesce threshold
        BlockMetaData block = createBlockWithColumns(
            new ColMeta("col_a", 100, 500),
            new ColMeta("col_b", 700, 300),
            new ColMeta("col_c", 1100, 200)
        );
        assertThat(ColumnChunkPrefetcher.computePrefetchBytes(block, null), equalTo(HeapFootprint.byteArrayBytes(1200)));
    }

    public void testComputePrefetchBytesWithProjection() {
        // col_a [100,600) and col_c [1100,1300): gap of 500 < 512KB and no larger than col_a, merged to [100, 1300) = 1200
        BlockMetaData block = createBlockWithColumns(
            new ColMeta("col_a", 100, 500),
            new ColMeta("col_b", 700, 300),
            new ColMeta("col_c", 1100, 200)
        );
        assertThat(
            ColumnChunkPrefetcher.computePrefetchBytes(block, Set.of("col_a", "col_c")),
            equalTo(HeapFootprint.byteArrayBytes(1200))
        );
    }

    public void testComputePrefetchBytesNoMatchingProjection() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("col_a", 100, 500));
        assertThat(ColumnChunkPrefetcher.computePrefetchBytes(block, Set.of("nonexistent")), equalTo(0L));
    }

    public void testComputePrefetchBytesNullProjection() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("col_a", 100, 500));
        assertThat(ColumnChunkPrefetcher.computePrefetchBytes(block, null), equalTo(HeapFootprint.byteArrayBytes(500)));
    }

    public void testComputePrefetchBytesSkipsZeroSizeColumns() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("col_a", 100, 500), new ColMeta("col_b", 700, 0));
        assertThat(ColumnChunkPrefetcher.computePrefetchBytes(block, null), equalTo(HeapFootprint.byteArrayBytes(500)));
    }

    public void testComputePrefetchBytesIncludesCoalescingGaps() {
        // Two columns separated by a gap smaller than DEFAULT_MAX_COALESCE_GAP (512KB) and no larger than the first.
        // The merged range should include the gap bytes, not just the column data.
        BlockMetaData block = createBlockWithColumns(new ColMeta("col_a", 0, 100), new ColMeta("col_b", 200, 100));
        long prefetchBytes = ColumnChunkPrefetcher.computePrefetchBytes(block, null);
        // Merged range: [0, 300) = 300 bytes (includes the 100-byte gap)
        assertThat(prefetchBytes, equalTo(HeapFootprint.byteArrayBytes(300)));
    }

    /**
     * The look-ahead estimate is the heap the merged buffers occupy, not their payload: a range just over half a G1
     * region is humongous and rounds up to whole regions, so admitting its payload would overshoot the watermark cap
     * by the rounding once the buffer allocates. Two ranges separated by more than the coalescing gap stay two
     * buffers, each rounded on its own.
     */
    public void testComputePrefetchBytesSumsPerBufferFootprint() {
        long gap = CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP;
        int chunk = 3 * 1024 * 1024;
        BlockMetaData block = createBlockWithColumns(new ColMeta("col_a", 0, chunk), new ColMeta("col_b", chunk + gap + 1, chunk));
        long expected = 2 * HeapFootprint.byteArrayBytes(chunk);
        assertThat(ColumnChunkPrefetcher.computePrefetchBytes(block, null), equalTo(expected));
        assertThat(ColumnChunkPrefetcher.computePrefetchBytes(block, Set.of("col_a")), equalTo(HeapFootprint.byteArrayBytes(chunk)));
    }

    public void testComputePrefetchBytesEmptyBlock() {
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(0);
        assertThat(ColumnChunkPrefetcher.computePrefetchBytes(block, null), equalTo(0L));
    }

    public void testDecodeWorkingSetIncludesUncompressedAndValueWidth() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("col_a", 100, 500));
        long dest = HeapFootprint.byteArrayBytes(500);
        long values = 100L * 8L;
        assertThat(ParquetDecodeWorkingSet.estimateBytes(block, null), equalTo(dest + values));
        assertThat(ParquetDecodeWorkingSet.estimateBytes(block, Set.of("nonexistent")), equalTo(0L));
        long io = ColumnChunkPrefetcher.computePrefetchBytes(block, null);
        assertThat(ParquetDecodeWorkingSet.admitBytes(block, null), equalTo(io + dest + values));
        assertTrue("ticket must exceed I/O-only footprint", ParquetDecodeWorkingSet.admitBytes(block, null) > io);
    }

    public void testDecodeWorkingSetFloorsDestFromCompressedWhenUncompressedMissing() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("col_a", 100, 0L, 500, 0L, Set.of(Encoding.PLAIN)));
        assertEquals(0L, block.getColumns().getFirst().getTotalUncompressedSize());
        assertEquals(500L, block.getColumns().getFirst().getTotalSize());
        long dest = HeapFootprint.byteArrayBytes(500);
        long values = 100L * 8L;
        assertThat(ParquetDecodeWorkingSet.estimateBytes(block, null), equalTo(dest + values));
    }

    public void testDecodeWorkingSetIncludesDictionaryCopy() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("col", 100, 50, 200, Set.of(Encoding.RLE_DICTIONARY, Encoding.PLAIN)));
        long dest = HeapFootprint.byteArrayBytes(200);
        long dict = HeapFootprint.byteArrayBytes(50);
        long values = 100L * 8L;
        assertThat(ParquetDecodeWorkingSet.estimateBytes(block, null), equalTo(dest + dict + values));
    }

    public void testDictionaryPageRangeUnsetOffsetUsesStartingPos() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("min_fl", 4, 0, 200, Set.of(Encoding.RLE_DICTIONARY, Encoding.PLAIN)));
        ColumnChunkMetaData column = block.getColumns().getFirst();
        assertEquals(0L, column.getDictionaryPageOffset());
        assertEquals(4L, column.getStartingPos());
        assertTrue(column.hasDictionaryPage());

        CoalescedRangeReader.ByteRange range = ColumnChunkPrefetcher.dictionaryPageRange(column, 100);
        assertEquals(new CoalescedRangeReader.ByteRange(4, 96), range);
    }

    public void testDictionaryPageRangeUnsetOffsetSkippedWhenNoGap() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("min_fl", 4, 0, 200, Set.of(Encoding.RLE_DICTIONARY, Encoding.PLAIN)));
        ColumnChunkMetaData column = block.getColumns().getFirst();

        assertNull(ColumnChunkPrefetcher.dictionaryPageRange(column, 4));
        assertNull("must not treat Thrift-omitted dict offset as file offset 0", ColumnChunkPrefetcher.dictionaryPageRange(column, 0));
    }

    public void testDictionaryPageRangeExplicitOffsetBeforeFirstDataPage() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("col", 100, 50, 200, Set.of(Encoding.RLE_DICTIONARY, Encoding.PLAIN)));
        ColumnChunkMetaData column = block.getColumns().getFirst();
        assertEquals(50L, column.getDictionaryPageOffset());
        assertEquals(50L, column.getStartingPos());

        CoalescedRangeReader.ByteRange range = ColumnChunkPrefetcher.dictionaryPageRange(column, 100);
        assertEquals(new CoalescedRangeReader.ByteRange(50, 50), range);
    }

    public void testDictionaryPageRangeAbsentWithoutDictionaryEncodings() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("col", 4, 200));
        ColumnChunkMetaData column = block.getColumns().getFirst();
        assertFalse(column.hasDictionaryPage());
        assertNull(ColumnChunkPrefetcher.dictionaryPageRange(column, 100));
    }

    public void testComputeFilteredPageRangesPrefetchesUnsetDictionaryGap() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("min_fl", 4, 0, 200, Set.of(Encoding.RLE_DICTIONARY, Encoding.PLAIN)));
        ColumnChunkMetaData column = block.getColumns().getFirst();
        OffsetIndex offsetIndex = ParquetMetadataConverter.fromParquetOffsetIndex(
            new org.apache.parquet.format.OffsetIndex(List.of(new PageLocation(100, 32, 0)))
        );
        var schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("min_fl").named("test");
        try (
            PreloadedRowGroupMetadata metadata = new PreloadedRowGroupMetadata(
                Map.of(),
                Map.of(PreloadedRowGroupMetadata.key(0, column), offsetIndex),
                schema
            )
        ) {
            List<CoalescedRangeReader.ByteRange> ranges = ColumnChunkPrefetcher.computeFilteredPageRanges(
                block,
                RowRanges.of(0, 10, block.getRowCount()),
                metadata,
                0,
                Set.of("min_fl"),
                block.getRowCount()
            );
            assertTrue("must not prefetch PAR1 at offset 0", ranges.stream().noneMatch(r -> r.offset() == 0));
            assertTrue(
                "filtered prefetch must cover the dictionary gap [4, 100)",
                ranges.stream().anyMatch(r -> r.offset() <= 4 && r.end() >= 100)
            );
        }
    }

    /**
     * Narrow projection over interleaved columns: a hole is fetched only while the holes of its merged range stay
     * within the useful bytes, so no read buffer is more than half waste.
     */
    public void testInterleavedProjectionBoundsBufferedBytes() throws Exception {
        // a | wide | b | narrow | c | wide | d: only the hole between b and c is small enough to share a GET.
        BlockMetaData block = createBlockWithColumns(
            new ColMeta("a", 1000, 4000),
            new ColMeta("wide_1", 5000, 60_000),
            new ColMeta("b", 65_000, 4000),
            new ColMeta("narrow", 69_000, 1000),
            new ColMeta("c", 70_000, 4000),
            new ColMeta("wide_2", 74_000, 60_000),
            new ColMeta("d", 134_000, 4000)
        );
        Set<String> projection = Set.of("a", "b", "c", "d");
        List<Long> expectedGets = List.of(4000L, 9000L, 4000L);
        long useful = 16_000;
        long buffered = 2 * HeapFootprint.byteArrayBytes(4000) + HeapFootprint.byteArrayBytes(9000);
        // Fixture sanity: the expected buffers respect the bound, the whole span would not.
        assertThat(buffered, lessThanOrEqualTo(2 * useful));
        assertThat("the plain gap rule buffers the whole span", HeapFootprint.byteArrayBytes(137_000), greaterThan(2 * useful));
        assertThat(ColumnChunkPrefetcher.computePrefetchBytes(block, projection), equalTo(buffered));

        List<Long> gets = new ArrayList<>();
        StorageObject storage = new TestStorageObject() {
            @Override
            public InputStream newStream(long position, long length) throws IOException {
                gets.add(length);
                return super.newStream(position, length);
            }
        };
        ColumnChunkPrefetcher.PrefetchedChunks sync = ColumnChunkPrefetcher.fetchSync(storage, block, projection, breaker);
        try {
            assertThat(breaker.getUsed(), equalTo(buffered));
            assertThat(gets, equalTo(expectedGets));
            assertThat(sync.chunks().keySet(), equalTo(Set.of(1000L, 65_000L, 134_000L)));
        } finally {
            sync.release().close();
        }
        gets.clear();
        // The default async read runs inline on the caller, so the future is already complete.
        ColumnChunkPrefetcher.PrefetchedChunks async = ColumnChunkPrefetcher.prefetchAsync(storage, block, projection, breaker).get();
        try {
            assertThat(breaker.getUsed(), equalTo(buffered));
            assertThat(gets, equalTo(expectedGets));
        } finally {
            async.release().close();
        }
    }

    /**
     * Filtered page ranges keep their holes out: merged in, a hole would pass for useful bytes at read time and
     * let the read take a second hole on top of it.
     */
    public void testFilteredPageRangesDoNotCountHolesAsUseful() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("col", 1000, 7000));
        // Pages of 20 rows; the row ranges skip the second (1000 bytes) and the fourth (3000 bytes).
        try (
            PreloadedRowGroupMetadata metadata = offsetIndexMetadata(
                block,
                new PageLocation(1000, 1000, 0),
                new PageLocation(2000, 1000, 20),
                new PageLocation(3000, 1000, 40),
                new PageLocation(4000, 3000, 60),
                new PageLocation(7000, 1000, 80)
            )
        ) {
            RowRanges rowRanges = RowRanges.ofSorted(new long[] { 0, 40, 80 }, new long[] { 20, 60, 100 }, block.getRowCount());
            List<CoalescedRangeReader.ByteRange> ranges = ColumnChunkPrefetcher.computeFilteredPageRanges(
                block,
                rowRanges,
                metadata,
                0,
                Set.of("col"),
                block.getRowCount()
            );
            assertThat(
                ranges,
                equalTo(
                    List.of(
                        new CoalescedRangeReader.ByteRange(1000, 1000),
                        new CoalescedRangeReader.ByteRange(3000, 1000),
                        new CoalescedRangeReader.ByteRange(7000, 1000)
                    )
                )
            );
            // The read takes the first hole (1000 <= 1000 useful) but not the second (3000 > 2000 useful - 1000 waste).
            long buffered = HeapFootprint.byteArrayBytes(3000) + HeapFootprint.byteArrayBytes(1000);
            assertThat(ColumnChunkPrefetcher.computePrefetchBytes(ranges), equalTo(buffered));
            ColumnChunkPrefetcher.PrefetchedChunks fetched = ColumnChunkPrefetcher.fetchSync(
                new TestStorageObject(),
                block,
                Set.of("col"),
                rowRanges,
                metadata,
                0,
                block.getRowCount(),
                breaker
            );
            try {
                assertThat(breaker.getUsed(), equalTo(buffered));
            } finally {
                fetched.release().close();
            }
        }
    }

    /**
     * Surviving pages reach the read unmerged, so a run of adjacent pages too long for one GET tops up the GET
     * before it: merged first, the run would leave the page ahead of it in a GET of its own.
     */
    public void testFilteredPageRangesLetLongRunFillPrecedingRead() {
        long page = CoalescedRangeReader.MAX_MERGED_RANGE_BYTES / 8;
        BlockMetaData block = createBlockWithColumns(new ColMeta("col", 1000, 1500 + 9 * page));
        // Eleven pages of 9 rows, the last taking the rest; the row ranges skip the second (500 bytes).
        PageLocation[] pages = new PageLocation[11];
        pages[0] = new PageLocation(1000, 1000, 0);
        pages[1] = new PageLocation(2000, 500, 9);
        for (int p = 2; p < pages.length; p++) {
            pages[p] = new PageLocation(2500 + (p - 2) * page, (int) page, 9L * p);
        }
        try (PreloadedRowGroupMetadata metadata = offsetIndexMetadata(block, pages)) {
            List<CoalescedRangeReader.ByteRange> ranges = ColumnChunkPrefetcher.computeFilteredPageRanges(
                block,
                RowRanges.ofSorted(new long[] { 0, 18 }, new long[] { 9, 100 }, block.getRowCount()),
                metadata,
                0,
                Set.of("col"),
                block.getRowCount()
            );
            // The first page, the hole and seven large pages fill one read; the last two large pages share the next.
            assertEquals(2, CoalescedRangeReader.mergeRanges(ranges, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP, true).size());
        }
    }

    public void testFilteredManySmallPagesRetainOneChunkPerMergedRead() throws Exception {
        int pageCount = 101;
        int pageSize = 10;
        long firstOffset = 1000;
        BlockMetaData block = createBlockWithColumns(new ColMeta("col", firstOffset, pageCount * pageSize));
        block.setRowCount(pageCount);
        PageLocation[] pages = new PageLocation[pageCount];
        for (int p = 0; p < pageCount; p++) {
            pages[p] = new PageLocation(firstOffset + (long) p * pageSize, pageSize, p);
        }
        AtomicInteger reads = new AtomicInteger();
        StorageObject storage = new TestStorageObject() {
            @Override
            public InputStream newStream(long position, long length) throws IOException {
                reads.incrementAndGet();
                byte[] data = new byte[(int) length];
                for (int i = 0; i < data.length; i++) {
                    data[i] = (byte) ((position + i) & 0xFF);
                }
                return new ByteArrayInputStream(data);
            }
        };
        RowRanges selected = RowRanges.of(0, pageCount - 1L, pageCount);
        try (PreloadedRowGroupMetadata metadata = offsetIndexMetadata(block, pages)) {
            ColumnChunkPrefetcher.PrefetchedChunks sync = ColumnChunkPrefetcher.fetchSync(
                storage,
                block,
                Set.of("col"),
                selected,
                metadata,
                0,
                pageCount,
                breaker
            );
            try {
                assertEquals(1, reads.get());
                assertMergedPageCoverage(sync, firstOffset, pageSize, pageCount - 1);
            } finally {
                sync.release().close();
            }
            assertEquals(0L, breaker.getUsed());

            ColumnChunkPrefetcher.PrefetchedChunks async = ColumnChunkPrefetcher.prefetchAsync(
                storage,
                block,
                Set.of("col"),
                selected,
                metadata,
                0,
                pageCount,
                breaker
            ).get();
            try {
                assertEquals(2, reads.get());
                assertMergedPageCoverage(async, firstOffset, pageSize, pageCount - 1);
            } finally {
                async.release().close();
            }
            assertEquals(0L, breaker.getUsed());
        }
    }

    private static void assertMergedPageCoverage(
        ColumnChunkPrefetcher.PrefetchedChunks fetched,
        long firstOffset,
        int pageSize,
        int selectedPages
    ) {
        assertEquals(1, fetched.chunks().size());
        for (int page : new int[] { 0, selectedPages / 2, selectedPages - 1 }) {
            long pageOffset = firstOffset + (long) page * pageSize;
            Map.Entry<Long, ColumnChunkPrefetcher.PrefetchedChunk> entry = fetched.chunks().floorEntry(pageOffset);
            assertNotNull(entry);
            ColumnChunkPrefetcher.PrefetchedChunk chunk = entry.getValue();
            assertTrue(chunk.covers(pageOffset, pageSize));
            int offsetInChunk = Math.toIntExact(pageOffset - chunk.offset());
            assertEquals(0, chunk.data().position());
            assertEquals((byte) (pageOffset & 0xFF), chunk.data().get(offsetInChunk));
            assertEquals((byte) ((pageOffset + pageSize - 1) & 0xFF), chunk.data().get(offsetInChunk + pageSize - 1));
        }
    }

    /** Pages sharing an offset in a corrupt OffsetIndex are represented by one covering merged buffer. */
    public void testFilteredFetchCoalescesSharedOffsetRanges() {
        BlockMetaData block = createBlockWithColumns(new ColMeta("col", 1000, 400));
        try (
            PreloadedRowGroupMetadata metadata = offsetIndexMetadata(
                block,
                new PageLocation(1000, 100, 0),
                new PageLocation(1000, 300, 20),
                new PageLocation(1000, 200, 40),
                new PageLocation(1300, 100, 60)
            )
        ) {
            ColumnChunkPrefetcher.PrefetchedChunks fetched = ColumnChunkPrefetcher.fetchSync(
                new TestStorageObject(),
                block,
                Set.of("col"),
                RowRanges.of(0, 60, block.getRowCount()),
                metadata,
                0,
                block.getRowCount(),
                breaker
            );
            try {
                assertEquals(1, fetched.chunks().size());
                assertEquals(300, fetched.chunks().get(1000L).length());
            } finally {
                fetched.release().close();
            }
        }
    }

    /** Metadata holding an OffsetIndex of {@code pages} for the only column of {@code block}. */
    private static PreloadedRowGroupMetadata offsetIndexMetadata(BlockMetaData block, PageLocation... pages) {
        ColumnChunkMetaData column = block.getColumns().getFirst();
        return new PreloadedRowGroupMetadata(
            Map.of(),
            Map.of(
                PreloadedRowGroupMetadata.key(0, column),
                ParquetMetadataConverter.fromParquetOffsetIndex(new org.apache.parquet.format.OffsetIndex(List.of(pages)))
            ),
            Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named(column.getPath().toDotString()).named("test")
        );
    }

    public void testPrefetchedChunkCovers() {
        ByteBuffer data = ByteBuffer.allocate(100);
        ColumnChunkPrefetcher.PrefetchedChunk chunk = new ColumnChunkPrefetcher.PrefetchedChunk(200, 100, data);

        assertTrue(chunk.covers(200, 50));
        assertTrue(chunk.covers(200, 100));
        assertTrue(chunk.covers(250, 50));
        assertFalse(chunk.covers(199, 50));
        assertFalse(chunk.covers(250, 51));
        assertFalse(chunk.covers(300, 1));
    }

    public void testFindCoveringChunkLooksPastShorterOverlap() {
        ColumnChunkPrefetcher.PrefetchedChunk outer = new ColumnChunkPrefetcher.PrefetchedChunk(100, 300, ByteBuffer.allocate(300));
        ColumnChunkPrefetcher.PrefetchedChunk inner = new ColumnChunkPrefetcher.PrefetchedChunk(200, 100, ByteBuffer.allocate(100));
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> chunks = new TreeMap<>(Map.of(100L, outer, 200L, inner));

        assertSame(inner, ColumnChunkPrefetcher.findCoveringChunk(chunks, 250, 50));
        assertSame(outer, ColumnChunkPrefetcher.findCoveringChunk(chunks, 300, 50));
        assertNull(ColumnChunkPrefetcher.findCoveringChunk(chunks, 400, 1));
    }

    public void testPrefetchedChunkSliceUsesBufferPosition() {
        ByteBuffer data = ByteBuffer.allocate(110);
        for (int i = 0; i < data.capacity(); i++) {
            data.put(i, (byte) i);
        }
        data.position(10);
        ColumnChunkPrefetcher.PrefetchedChunk chunk = new ColumnChunkPrefetcher.PrefetchedChunk(200, 100, data);

        ByteBuffer slice = chunk.slice(250, 2);
        assertEquals(0, slice.position());
        assertEquals(2, slice.remaining());
        assertEquals((byte) 60, slice.get(0));
        assertEquals((byte) 61, slice.get(1));
    }

    public void testFetchSyncEmptyRanges() {
        byte[] fileData = new byte[1000];
        StorageObject storage = createStorageObject(fileData);
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(0);

        ColumnChunkPrefetcher.PrefetchedChunks prefetched = ColumnChunkPrefetcher.fetchSync(storage, block, null, breaker);
        try {
            assertThat(prefetched.chunks().isEmpty(), equalTo(true));
        } finally {
            prefetched.release().close();
        }
    }

    // --- helpers ---

    private record ColMeta(
        String name,
        long firstDataPageOffset,
        long dictionaryPageOffset,
        long totalSize,
        long totalUncompressedSize,
        Set<Encoding> encodings
    ) {
        ColMeta(String name, long startPos, long totalSize) {
            this(name, startPos, 0L, totalSize, totalSize, Set.of(Encoding.PLAIN));
        }

        ColMeta(String name, long firstDataPageOffset, long dictionaryPageOffset, long totalSize, Set<Encoding> encodings) {
            this(name, firstDataPageOffset, dictionaryPageOffset, totalSize, totalSize, encodings);
        }
    }

    private static StorageObject throwingOnRead(Exception failure) {
        return new TestStorageObject() {
            @Override
            public InputStream newStream(long position, long length) throws IOException {
                if (failure instanceof IOException ioException) {
                    throw ioException;
                }
                if (failure instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw new IOException(failure);
            }
        };
    }

    private static class TestStorageObject extends AbstractTestStorageObject {
        @Override
        public InputStream newStream(long position, long length) throws IOException {
            return new ByteArrayInputStream(new byte[(int) length]);
        }

        @Override
        public long length() {
            return Long.MAX_VALUE;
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
        public StoragePath path() {
            return StoragePath.of("test://synthetic.parquet");
        }
    }

    @SuppressWarnings("deprecation")
    private static BlockMetaData createBlockWithColumns(ColMeta... cols) {
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(100);
        for (ColMeta col : cols) {
            ColumnChunkMetaData chunk = ColumnChunkMetaData.get(
                ColumnPath.get(col.name),
                PrimitiveType.PrimitiveTypeName.INT64,
                CompressionCodecName.UNCOMPRESSED,
                col.encodings,
                org.apache.parquet.column.statistics.Statistics.createStats(
                    Types.required(PrimitiveType.PrimitiveTypeName.INT64).named(col.name)
                ),
                col.firstDataPageOffset,
                col.dictionaryPageOffset,
                100,
                col.totalSize,
                col.totalUncompressedSize
            );
            block.addColumn(chunk);
        }
        return block;
    }

    private StorageObject createStorageObject(byte[] data) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = (int) position;
                int len = (int) Math.min(length, data.length - position);
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("test://test.parquet");
            }
        };
    }

    public void testExactColumnPathSeparatesLiteralFromNestedCollision() {
        ColumnPath literalPath = ColumnPath.get("a.b");
        ColumnPath nestedPath = ColumnPath.get("a", "b");
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(100);
        block.addColumn(
            ColumnChunkMetaData.get(
                literalPath,
                PrimitiveType.PrimitiveTypeName.INT64,
                CompressionCodecName.UNCOMPRESSED,
                Set.of(Encoding.PLAIN),
                org.apache.parquet.column.statistics.Statistics.createStats(
                    Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("a.b")
                ),
                100L,
                0L,
                100,
                64L,
                128L
            )
        );
        block.addColumn(
            ColumnChunkMetaData.get(
                nestedPath,
                PrimitiveType.PrimitiveTypeName.INT64,
                CompressionCodecName.UNCOMPRESSED,
                Set.of(Encoding.PLAIN),
                org.apache.parquet.column.statistics.Statistics.createStats(
                    Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("b")
                ),
                5000L,
                0L,
                100,
                512L,
                1024L
            )
        );

        List<CoalescedRangeReader.ByteRange> exactRanges = ColumnChunkPrefetcher.computeColumnChunkRangesForPaths(
            block,
            Set.of(literalPath)
        );
        assertEquals(List.of(new CoalescedRangeReader.ByteRange(100L, 64L)), exactRanges);

        List<CoalescedRangeReader.ByteRange> legacyRanges = ColumnChunkPrefetcher.computeColumnChunkRanges(block, Set.of("a.b"));
        assertEquals(2, legacyRanges.size());

        long exactDecode = ParquetDecodeWorkingSet.estimateBytesForPaths(block, Set.of(literalPath));
        long nestedDecode = ParquetDecodeWorkingSet.estimateBytesForPaths(block, Set.of(nestedPath));
        long legacyDecode = ParquetDecodeWorkingSet.estimateBytes(block, Set.of("a.b"));
        assertEquals(exactDecode + nestedDecode, legacyDecode);
        assertTrue(exactDecode < legacyDecode);
    }
}
