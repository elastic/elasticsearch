/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.blobcache.BlobCacheMetrics;
import org.elasticsearch.blobcache.shared.DefaultEvictionPolicy;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.datasource.gzip.GzipDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.junit.After;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.zip.GZIPOutputStream;

import static org.elasticsearch.node.Node.NODE_NAME_SETTING;

/**
 * Reads through a real {@link SharedBlobCacheService} on a temporary data path, over a fake store that counts the requests it serves.
 */
public class ByteCachedStorageObjectTests extends ESTestCase {

    private static final int REGION_SIZE = 64 * 1024;
    private static final int CACHE_SIZE = 16 * REGION_SIZE;
    /** The default region size, sixteen stream chunks. */
    private static final int PRODUCTION_REGION_SIZE = 4 * 1024 * 1024;
    private static final DirectBufferFactory HEAP = length -> new DirectReadBuffer(ByteBuffer.allocate(length), () -> {});

    private DeterministicTaskQueue taskQueue;
    private NodeEnvironment environment;
    private SharedBlobCacheService<ByteCacheKey> service;
    private DatasetByteCache cache;

    private void startCache(Executor fillExecutor) throws IOException {
        startCache(fillExecutor, Long.MAX_VALUE);
    }

    private void startCache(Executor fillExecutor, long maxFillHeap) throws IOException {
        startCache(fillExecutor, maxFillHeap, Long.MAX_VALUE);
    }

    private void startCache(Executor fillExecutor, long maxFillHeap, long maxStreamHeap) throws IOException {
        startCache(fillExecutor, maxFillHeap, maxStreamHeap, REGION_SIZE);
    }

    /**
     * Starts the cache with {@code regionSize} regions, sixteen of them. The tests mostly use regions smaller than a stream chunk, so a
     * chunk always ends at its region's end; {@link #PRODUCTION_REGION_SIZE} is the default region size, sixteen chunks long, where a
     * chunk ends inside its region and one region is written by several chunks.
     */
    private void startCache(Executor fillExecutor, long maxFillHeap, long maxStreamHeap, int regionSize) throws IOException {
        Settings settings = Settings.builder()
            .put(NODE_NAME_SETTING.getKey(), "node")
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(16L * regionSize).getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSize).getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSize).getStringRep())
            .put("path.home", createTempDir())
            .build();
        taskQueue = new DeterministicTaskQueue();
        environment = new NodeEnvironment(settings, TestEnvironment.newEnvironment(settings));
        service = new SharedBlobCacheService<>(
            environment,
            settings,
            taskQueue.getThreadPool(),
            fillExecutor,
            BlobCacheMetrics.NOOP,
            System::nanoTime,
            new DefaultEvictionPolicy<>(),
            DatasetByteCache.CACHE_FILE_NAME
        );
        cache = new DatasetByteCache(service, fillExecutor, maxFillHeap, maxStreamHeap);
    }

    @After
    public void closeCache() throws Exception {
        if (cache != null) {
            cache.close();
        }
        if (environment != null) {
            environment.close();
        }
    }

    public void testSecondAsyncReadIsServedWithNoStorageRead() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/a.parquet", 3 * REGION_SIZE + 1234, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/a.parquet"));

        long position = REGION_SIZE - 100;
        int length = 5000;
        assertArrayEquals(slice(content, position, length), readAsync(object, position, length));
        assertEquals("the range crosses a region boundary and is still one request, as without the cache", 1, store.fetches.get());
        assertEquals("a miss serves nothing from the cache", 0L, cache.counters().readBytes.sum());
        assertArrayEquals(slice(content, position, length), readAsync(object, position, length));
        assertEquals("the second read must not reach the store", 1, store.fetches.get());
        assertEquals(length, cache.counters().readBytes.sum());
    }

    public void testSecondBlockingReadIsServedWithNoStorageRead() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/b.csv", 2 * REGION_SIZE + 77, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/b.csv"));

        long position = 123;
        int length = REGION_SIZE + 500;
        assertArrayEquals(slice(content, position, length), readBlocking(object, position, length));
        int afterFirst = store.fetches.get();
        assertEquals("the range crosses a region boundary and is still one request, as without the cache", 1, afterFirst);
        assertEquals("a miss serves nothing from the cache", 0L, cache.counters().readBytes.sum());
        assertArrayEquals(slice(content, position, length), readBlocking(object, position, length));
        assertEquals("the second read must not reach the store", afterFirst, store.fetches.get());
        assertEquals(length, cache.counters().readBytes.sum());
    }

    /** A fill the retry layer retries allocates a buffer per attempt against one heap reservation, and succeeds. */
    public void testRetriedAsyncFillAllocatesPerAttempt() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE, 1024 * 1024);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/r.parquet", 2 * REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/r.parquet"));
        store.failedAsyncAttempts.set(2);

        assertArrayEquals(slice(content, 1000, 9000), readAsync(object, 1000, 9000));
        assertEquals(0L, (long) cache.counters().snapshot().get("fills_refused_for_heap"));
        assertEquals("the fill's heap reservation is released once, after its last buffer", 0L, cache.fillHeapInUse());
        assertArrayEquals(slice(content, 1000, 9000), readAsync(object, 1000, 9000));
        assertEquals("the second read is a hit", 1, store.fetches.get());
    }

    public void testRewrittenObjectIsNotServedStale() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        String path = "s3://bucket/d.parquet";
        byte[] v1 = store.put(path, 50_000, "v1");
        StorageProvider provider = cache.wrap(store.provider());
        assertArrayEquals(slice(v1, 100, 4000), readAsync(provider.newObject(StoragePath.of(path)), 100, 4000));

        // Same path, same length, a new version and new bytes.
        byte[] v2 = store.put(path, 50_000, "v2");
        assertFalse(Arrays.equals(v1, v2));
        int before = store.fetches.get();
        assertArrayEquals(slice(v2, 100, 4000), readAsync(provider.newObject(StoragePath.of(path)), 100, 4000));
        assertArrayEquals(slice(v2, 100, 4000), readBlocking(provider.newObject(StoragePath.of(path)), 100, 4000));
        assertEquals("the new version is fetched once, not served from the old one", before + 1, store.fetches.get());
    }

    public void testObjectWithoutVersionPassesThrough() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/e.csv", 10_000, null);
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/e.csv"));
        assertArrayEquals(slice(content, 0, 500), readBlocking(object, 0, 500));
        assertArrayEquals(slice(content, 0, 500), readBlocking(object, 0, 500));
        assertEquals(2, store.fetches.get());
    }

    /**
     * Neither a miss nor a hit holds a thread: the store parks the miss's request and the call returns at once; completing the request
     * completes the read, before the fill pool has written anything; a hit completes before the call returns.
     */
    public void testAsyncReadHoldsNoThread() throws Exception {
        DeterministicTaskQueue fills = new DeterministicTaskQueue();
        Executor fillExecutor = fills::scheduleNow;
        startCache(fillExecutor);
        FakeStore store = new FakeStore();
        store.parkAsync = true;
        byte[] content = store.put("s3://bucket/f.parquet", 2 * REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/f.parquet"));

        PlainActionFuture<DirectReadBuffer> miss = new PlainActionFuture<>();
        object.startReadBytesAsync(300, 2000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, miss);
        fills.runAllRunnableTasks();
        assertFalse("the miss waits for the store", miss.isDone());
        assertEquals(1, store.parked.size());

        store.parked.remove(0).accept(null);
        assertTrue("the miss completes with its request, not with the cache write", miss.isDone());
        assertArrayEquals(slice(content, 300, 2000), bytes(miss.actionGet()));
        assertTrue("the bytes are written to the cache behind the reader, on the fill pool", fills.hasRunnableTasks());
        fills.runAllRunnableTasks();

        PlainActionFuture<DirectReadBuffer> hit = new PlainActionFuture<>();
        object.startReadBytesAsync(300, 2000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, hit);
        assertTrue("a hit completes on the calling thread", hit.isDone());
        assertFalse(fills.hasRunnableTasks());
        assertArrayEquals(slice(content, 300, 2000), bytes(hit.actionGet()));
        assertEquals(1, store.fetches.get());
    }

    /**
     * A reader cold on bytes another reader is fetching makes its own request, as it would without the cache, and does not wait for
     * the other one: the other's failure (a cancelled query's, say) is only the other's.
     */
    public void testColdReaderDoesNotWaitForAnotherReadersRequest() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.parkAsync = true;
        byte[] content = store.put("s3://bucket/i.parquet", REGION_SIZE, "v1");
        StorageProvider provider = cache.wrap(store.provider());
        StorageObject first = provider.newObject(StoragePath.of("s3://bucket/i.parquet"));
        StorageObject second = provider.newObject(StoragePath.of("s3://bucket/i.parquet"));

        PlainActionFuture<DirectReadBuffer> firstRead = new PlainActionFuture<>();
        first.startReadBytesAsync(300, 2000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, firstRead);
        PlainActionFuture<DirectReadBuffer> secondRead = new PlainActionFuture<>();
        second.startReadBytesAsync(400, 1000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, secondRead);
        assertEquals("each cold reader makes its own request", 2, store.parked.size());

        store.parked.remove(1).accept(null);
        assertArrayEquals("the second reader is served by its own request", slice(content, 400, 1000), bytes(secondRead.actionGet()));
        assertFalse(firstRead.isDone());
        assertArrayEquals(slice(content, 400, 1000), readBlocking(second, 400, 1000));
        assertEquals("the second reader's request is the only one served yet, and the blocking read is a hit", 1, store.fetches.get());

        store.parked.remove(0).accept(new IOException("boom"));
        Exception own = expectThrows(Exception.class, () -> firstRead.actionGet(10, TimeUnit.SECONDS));
        Throwable cause = ExceptionsHelper.unwrap(own, IOException.class);
        assertNotNull(own.toString(), cause);
        assertEquals("the reader whose request failed gets its failure", "boom", cause.getMessage());
        assertEquals(0L, cache.fillHeapInUse());
    }

    /** A blocking reader's own fetch that fails with an unchecked storage failure gets that failure, and storage is not read again. */
    public void testBlockingReadGetsItsOwnFetchsUncheckedFailure() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.put("s3://bucket/n.csv", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/n.csv"));
        store.failRequests = new IllegalStateException("object changed");

        IllegalStateException e = expectThrows(IllegalStateException.class, () -> readBlocking(object, 10, 100));
        assertEquals("object changed", e.getMessage());
        assertEquals("the failed fetch is not issued a second time around the cache", 1, store.fetches.get());
        assertEquals(0, cache.counters().fillsRefusedForHeap.sum());
    }

    /** An async fill whose fetch throws as it starts fails its reader, and leaves no gap behind that later readers wait on forever. */
    public void testAsyncFillThatThrowsAsItStartsFailsItsReader() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/p.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/p.parquet"));
        store.throwOnAsyncStart = new IllegalStateException("no client");

        PlainActionFuture<DirectReadBuffer> failed = new PlainActionFuture<>();
        object.startReadBytesAsync(100, 1000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, failed);
        Exception e = expectThrows(Exception.class, () -> failed.actionGet(10, TimeUnit.SECONDS));
        assertNotNull(e.toString(), ExceptionsHelper.unwrap(e, IllegalStateException.class));

        store.throwOnAsyncStart = null;
        assertArrayEquals(slice(content, 100, 1000), readAsync(object, 100, 1000));
    }

    /**
     * A listener that throws on its response, on a hit and on a miss, is called once, never gets a failure, gets its buffer released,
     * and its exception reaches the thread that completed the read: the caller's, as the store here completes on it.
     */
    public void testListenerThatThrowsGetsItsBufferReleased() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.put("s3://bucket/j.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/j.parquet"));
        readAsync(object, 0, 1000);
        int fetches = store.fetches.get();

        for (long position : new long[] { 0, 3 * SharedBytes.PAGE_SIZE }) {
            boolean hit = position == 0;
            CountingFactory factory = new CountingFactory();
            AtomicInteger responses = new AtomicInteger();
            AtomicInteger failures = new AtomicInteger();
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> object.startReadBytesAsync(position, 1000, factory, EsExecutors.DIRECT_EXECUTOR_SERVICE, new ActionListener<>() {
                    @Override
                    public void onResponse(DirectReadBuffer buffer) {
                        responses.incrementAndGet();
                        throw new IllegalStateException("listener failed");
                    }

                    @Override
                    public void onFailure(Exception e) {
                        failures.incrementAndGet();
                    }
                })
            );
            assertEquals("listener failed", e.getMessage());
            assertEquals(1, responses.get());
            assertEquals(0, failures.get());
            assertEquals(hit ? "a hit" : "a miss", 1, factory.allocations.get());
            assertEquals("the reader's buffer is released", 0, factory.open.get());
            assertEquals(hit ? fetches : fetches + 1, store.fetches.get());
        }
        assertEquals(0L, cache.fillHeapInUse());
    }

    /** An async fill that would pass the heap share of the fills in flight is refused, and the read goes around the cache. */
    public void testFillRefusedForHeapReadsAroundTheCache() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE, 100);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/k.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/k.parquet"));
        assertArrayEquals(slice(content, 0, 5000), readAsync(object, 0, 5000));
        assertEquals(1L, (long) cache.counters().snapshot().get("fills_refused_for_heap"));
        assertEquals("a fill refused for heap sends no request: the read around it is the read's only one", 1, store.fetches.get());
        assertEquals(0L, cache.fillHeapInUse());
    }

    /** The storage requests an async fill makes for a read are the read's own, so the query profile shows them. */
    public void testAsyncFillRequestsCountInTheReadersMetrics() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.put("s3://bucket/l.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/l.parquet"));
        readAsync(object, 0, 1000);
        assertEquals(store.fetches.get(), object.metrics().requestCount());
        assertTrue(object.metrics().requestCount() > 0);
        object.close();
    }

    /**
     * A blocking miss neither writes the cache nor reads it back on the reading thread: it returns its bytes from its own request
     * before the fill pool has run, and the cache holds nothing of them until the fill pool writes them behind it.
     */
    public void testBlockingMissDoesNotWriteTheCacheOnTheReadingThread() throws Exception {
        DeterministicTaskQueue fills = new DeterministicTaskQueue();
        startCache(fills::scheduleNow);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/m.csv", 2 * REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/m.csv"));

        long position = REGION_SIZE - 1000;
        int length = 3000;
        assertArrayEquals(slice(content, position, length), readBlocking(object, position, length));
        assertEquals("one request, as without the cache", 1, store.fetches.get());
        assertEquals("the reading thread wrote nothing to the cache", 0L, cache.counters().fillBytes.sum());
        assertTrue("the write waits for the fill pool", fills.hasRunnableTasks());
        assertTrue("the fetched bytes hold their heap until they are written", cache.fillHeapInUse() > 0);

        fills.runAllRunnableTasks();
        assertTrue(cache.counters().fillBytes.sum() >= length);
        assertEquals(0L, cache.fillHeapInUse());
        assertArrayEquals(slice(content, position, length), readBlocking(object, position, length));
        assertEquals("once written, the bytes are served with no request", 1, store.fetches.get());
    }

    /**
     * A blocking reader cold on bytes an async reader is fetching does not wait for that fetch: it makes its own request and returns,
     * while the other request is still parked.
     */
    public void testBlockingMissDoesNotWaitForAnotherReadersFetch() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.parkAsync = true;
        byte[] content = store.put("s3://bucket/w.parquet", REGION_SIZE, "v1");
        StorageProvider provider = cache.wrap(store.provider());
        StorageObject asyncReader = provider.newObject(StoragePath.of("s3://bucket/w.parquet"));
        StorageObject blockingReader = provider.newObject(StoragePath.of("s3://bucket/w.parquet"));

        PlainActionFuture<DirectReadBuffer> parked = new PlainActionFuture<>();
        asyncReader.startReadBytesAsync(0, 8192, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, parked);
        assertEquals(1, store.parked.size());

        PlainActionFuture<byte[]> blocking = new PlainActionFuture<>();
        Thread reader = new Thread(() -> ActionListener.completeWith(blocking, () -> readBlocking(blockingReader, 100, 4000)));
        reader.start();
        try {
            assertArrayEquals(
                "the blocking reader returns while the other request is parked",
                slice(content, 100, 4000),
                blocking.actionGet(10, TimeUnit.SECONDS)
            );
            assertFalse(parked.isDone());
        } finally {
            store.parkAsync = false;
            for (Consumer<Exception> request : store.parked) {
                request.accept(null);
            }
            reader.join(TimeUnit.SECONDS.toMillis(10));
        }
        assertArrayEquals(slice(content, 0, 8192), bytes(parked.actionGet(10, TimeUnit.SECONDS)));
    }

    /** A write the fill pool refuses is dropped: the reader still gets its bytes, the heap is released and nothing is cached. */
    public void testWriteRefusedByTheFillPoolIsDropped() throws Exception {
        startCache(command -> { throw new EsRejectedExecutionException("full"); });
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/x.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/x.parquet"));

        assertArrayEquals(slice(content, 100, 2000), readAsync(object, 100, 2000));
        assertArrayEquals(slice(content, 100, 2000), readBlocking(object, 100, 2000));
        assertEquals("nothing was cached, so both reads made their request", 2, store.fetches.get());
        assertEquals(2L, cache.counters().fillsRejected.sum());
        assertEquals(0L, cache.counters().fillBytes.sum());
        assertEquals(0L, cache.fillHeapInUse());
    }

    /** A blocking miss refused for heap makes the uncached read, of its exact range, and caches nothing. */
    public void testBlockingMissRefusedForHeapReadsItsExactRange() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE, 100);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/y.csv", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/y.csv"));

        assertArrayEquals(slice(content, 10, 5000), readBlocking(object, 10, 5000));
        assertEquals(List.of(new Request(10, 5000)), store.requests);
        assertEquals(1L, cache.counters().fillsRefusedForHeap.sum());
        assertEquals(0L, cache.counters().fillBytes.sum());
        assertEquals(0L, cache.fillHeapInUse());
    }

    /**
     * A hit takes no per-query permit: with the query's only permit taken, a blocking and an async read of warm ranges return their
     * bytes at once, with no request.
     */
    public void testHitTakesNoQueryPermit() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/q.parquet", 2 * REGION_SIZE, "v1");
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(1, 50L, null);
        StorageObject object = new QueryBudgetedStorageProvider(cache.wrap(store.provider()), budget).newObject(
            StoragePath.of("s3://bucket/q.parquet")
        );
        assertArrayEquals(slice(content, 100, 3000), readBlocking(object, 100, 3000));
        assertArrayEquals(slice(content, 20_000, 3000), readAsync(object, 20_000, 3000));
        int requests = store.fetches.get();

        budget.acquire();
        try {
            assertArrayEquals(slice(content, 100, 3000), readBlocking(object, 100, 3000));
            assertArrayEquals(slice(content, 20_000, 3000), readAsync(object, 20_000, 3000));
            assertEquals(requests, store.fetches.get());
            assertEquals("the hits took no permit", 1, budget.inFlight());
        } finally {
            budget.release();
        }
    }

    /** A miss takes a per-query permit: with the query's only permit taken it is refused before any request, and then succeeds. */
    public void testMissTakesAQueryPermit() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/r2.parquet", REGION_SIZE, "v1");
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(1, 50L, null);
        StorageObject object = new QueryBudgetedStorageProvider(cache.wrap(store.provider()), budget).newObject(
            StoragePath.of("s3://bucket/r2.parquet")
        );
        budget.acquire();
        expectThrows(EsRejectedExecutionException.class, () -> readBlocking(object, 100, 1000));
        assertEquals("no request without a permit", 0, store.fetches.get());
        assertEquals(0L, cache.fillHeapInUse());
        budget.release();

        assertArrayEquals(slice(content, 100, 1000), readBlocking(object, 100, 1000));
        assertEquals(1, store.fetches.get());
        assertEquals(0, budget.inFlight());
    }

    /** A miss is retried by the retry layer under the cache: the read succeeds on its second attempt and its bytes are cached. */
    public void testMissIsRetriedUnderTheCache() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/t.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.retryingProvider()).newObject(StoragePath.of("s3://bucket/t.parquet"));
        // The first attempt's connection is reset before it returns a byte.
        store.failAfterBytes = 0;
        store.faultsLeft.set(1);

        assertArrayEquals(slice(content, 100, 1000), readBlocking(object, 100, 1000));
        assertEquals("one failed attempt and one retry", 2, store.fetches.get());
        assertEquals("one fill for the read, whatever its attempts", 1L, cache.counters().fillRequests.sum());
        assertEquals(0L, cache.fillHeapInUse());
        assertArrayEquals(slice(content, 100, 1000), readBlocking(object, 100, 1000));
        assertEquals("the second read is a hit", 2, store.fetches.get());
    }

    /** An async miss cancelled while it waits for a per-query permit fails its reader, releases its heap and makes no request. */
    public void testAsyncMissCancelledWhileWaitingForAPermitReleasesItsReservation() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.put("s3://bucket/u.parquet", REGION_SIZE, "v1");
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(1, 50L, null);
        StorageObject object = new QueryBudgetedStorageProvider(cache.wrap(store.provider()), budget).newObject(
            StoragePath.of("s3://bucket/u.parquet")
        );
        budget.acquire();
        try {
            PlainActionFuture<DirectReadBuffer> read = new PlainActionFuture<>();
            Releasable handle = object.startReadBytesAsync(100, 1000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, read);
            assertFalse(read.isDone());
            handle.close();
            expectThrows(Exception.class, () -> read.actionGet(10, TimeUnit.SECONDS));
            assertEquals(0L, cache.fillHeapInUse());
            assertEquals(0, store.fetches.get());
        } finally {
            budget.release();
        }
    }

    /** An async miss whose request is cancelled in flight, and fails with the cancellation, releases its heap. */
    public void testAsyncMissCancelledInFlightReleasesItsReservation() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.parkAsync = true;
        store.put("s3://bucket/v.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/v.parquet"));

        PlainActionFuture<DirectReadBuffer> read = new PlainActionFuture<>();
        object.startReadBytesAsync(100, 1000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, read).close();
        assertTrue("the request is reserved for", cache.fillHeapInUse() > 0);
        store.parked.remove(0).accept(new TaskCancelledException("cancelled"));
        expectThrows(Exception.class, () -> read.actionGet(10, TimeUnit.SECONDS));
        assertEquals(0L, cache.fillHeapInUse());
    }

    /** An async miss allocates the reader's buffer only once its bytes arrive, not for the length of its request. */
    public void testAsyncMissAllocatesTheReadersBufferWhenTheBytesArrive() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.parkAsync = true;
        byte[] content = store.put("s3://bucket/w2.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/w2.parquet"));
        CountingFactory factory = new CountingFactory();

        PlainActionFuture<DirectReadBuffer> read = new PlainActionFuture<>();
        object.startReadBytesAsync(100, 1000, factory, EsExecutors.DIRECT_EXECUTOR_SERVICE, read);
        assertEquals("nothing is allocated while the request is open", 0, factory.allocations.get());
        store.parked.remove(0).accept(null);
        assertEquals(1, factory.allocations.get());
        assertArrayEquals(slice(content, 100, 1000), bytes(read.actionGet(10, TimeUnit.SECONDS)));
        assertEquals(0, factory.open.get());
    }

    /** An async miss whose reader's buffer is refused when its bytes arrive fails its reader, releases its heap and caches nothing. */
    public void testAsyncMissWhoseBufferIsRefusedFailsItsReaderAndReleasesItsReservation() throws Exception {
        DeterministicTaskQueue fills = new DeterministicTaskQueue();
        startCache(fills::scheduleNow);
        FakeStore store = new FakeStore();
        store.put("s3://bucket/w3.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/w3.parquet"));
        DirectBufferFactory refusing = n -> { throw new IOException("no memory for the reader"); };

        PlainActionFuture<DirectReadBuffer> read = new PlainActionFuture<>();
        object.startReadBytesAsync(100, 1000, refusing, EsExecutors.DIRECT_EXECUTOR_SERVICE, read);
        Exception e = expectThrows(Exception.class, () -> read.actionGet(10, TimeUnit.SECONDS));
        assertNotNull(e.toString(), ExceptionsHelper.unwrap(e, IOException.class));
        assertEquals(0L, cache.fillHeapInUse());
        assertFalse("the fill pool got nothing", fills.hasRunnableTasks());
    }

    /** A read whose page-aligned range does not fit a fill buffer goes to storage unchanged and is counted as not cacheable. */
    public void testReadTooLongToCacheGoesToStorage() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        HugeObject huge = new HugeObject();
        StorageObject object = new ByteCachedStorageObject(huge, cache);
        DirectBufferFactory unused = n -> { throw new IllegalStateException("the cache must not allocate"); };
        PlainActionFuture<DirectReadBuffer> read = new PlainActionFuture<>();
        long length = Integer.MAX_VALUE - 100L;
        object.startReadBytesAsync(0, length, unused, EsExecutors.DIRECT_EXECUTOR_SERVICE, read);
        assertTrue(read.isDone());
        read.actionGet().close();
        assertEquals(List.of(new Request(0, length)), huge.requests);
        assertEquals(1L, cache.counters().notCacheable.sum());
    }

    /** A fetch that ends inside its page padding, past the reader's range, answers the reader and caches nothing. */
    public void testAsyncFetchShortOnlyInItsPagePaddingStillAnswersTheReader() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/sp.parquet", 10_000, "v1");
        store.extraKnownLength = 3000;
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/sp.parquet"));

        assertArrayEquals(slice(content, 9000, 1000), readAsync(object, 9000, 1000));
        assertEquals("nothing is cached from a short fetch", 0L, cache.counters().fillBytes.sum());
        assertEquals(0L, cache.fillHeapInUse());
    }

    /** A fetch that ends inside the reader's range fails the reader with an EOF naming the reader's range. */
    public void testAsyncFetchShortInsideTheReadersRangeFails() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.put("s3://bucket/sr.parquet", 10_000, "v1");
        store.extraKnownLength = 3000;
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/sr.parquet"));

        PlainActionFuture<DirectReadBuffer> read = new PlainActionFuture<>();
        object.startReadBytesAsync(9500, 1000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, read);
        Exception e = expectThrows(Exception.class, () -> read.actionGet(10, TimeUnit.SECONDS));
        EOFException eof = (EOFException) ExceptionsHelper.unwrap(e, EOFException.class);
        assertNotNull(e.toString(), eof);
        assertEquals("expected [1000] bytes at [9500], got [500]", eof.getMessage());
        assertEquals(0L, cache.fillHeapInUse());
    }

    /**
     * An async read into a {@link ByteBuffer} that is cold goes to the delegate's own entry point, uncached; once its range is cached by
     * another read it is served with no request.
     */
    public void testByteBufferAsyncReadIsServedFromTheCacheOrForwarded() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/bb.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/bb.parquet"));

        ByteBuffer cold = ByteBuffer.allocate(1000);
        PlainActionFuture<Integer> coldRead = new PlainActionFuture<>();
        object.readBytesAsync(100, cold, EsExecutors.DIRECT_EXECUTOR_SERVICE, coldRead);
        assertEquals(1000, (int) coldRead.actionGet(10, TimeUnit.SECONDS));
        assertArrayEquals(slice(content, 100, 1000), cold.array());
        assertEquals("forwarded to the delegate's own overload", 1, store.byteBufferAsyncReads.get());
        assertEquals(1, store.fetches.get());

        readBlocking(object, 100, 1000);
        int requests = store.fetches.get();
        ByteBuffer warm = ByteBuffer.allocate(1000);
        PlainActionFuture<Integer> warmRead = new PlainActionFuture<>();
        object.readBytesAsync(100, warm, EsExecutors.DIRECT_EXECUTOR_SERVICE, warmRead);
        assertEquals(1000, (int) warmRead.actionGet(10, TimeUnit.SECONDS));
        assertArrayEquals(slice(content, 100, 1000), warm.array());
        assertEquals(requests, store.fetches.get());
        assertEquals(1, store.byteBufferAsyncReads.get());
    }

    /** A blocking miss on an object shorter than its known length makes one request, returns the bytes there are and caches nothing. */
    public void testBlockingMissOnAnObjectShorterThanItsKnownLengthMakesOneRequest() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/sb.csv", 10_000, "v1");
        store.extraKnownLength = 3000;
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/sb.csv"));

        assertArrayEquals(slice(content, 9000, 1000), readBlocking(object, 9000, 1000));
        assertEquals(1, store.fetches.get());
        assertEquals(0L, cache.counters().fillBytes.sum());
        assertEquals(0L, cache.fillHeapInUse());
    }

    /** A cache write that fails on the fill pool releases its heap, and the range stays uncached. */
    public void testWriteThatFailsReleasesItsReservation() throws Exception {
        DeterministicTaskQueue fills = new DeterministicTaskQueue();
        startCache(fills::scheduleNow);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/wf.csv", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/wf.csv"));
        cache.cacheWriteHook(() -> { throw new UncheckedIOException(new IOException("disk failed")); });

        assertArrayEquals(slice(content, 100, 1000), readBlocking(object, 100, 1000));
        fills.runAllRunnableTasks();
        assertEquals(0L, cache.fillHeapInUse());
        cache.cacheWriteHook(null);
        assertArrayEquals(slice(content, 100, 1000), readBlocking(object, 100, 1000));
        assertEquals("the failed write cached nothing", 2, store.fetches.get());
    }

    /** A read of the end of an object whose length is not a whole number of pages is cached and served. */
    public void testReadEndingOnTheUnalignedTailIsCachedAndServed() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        int size = 2 * REGION_SIZE + 777;
        byte[] content = store.put("s3://bucket/tail.parquet", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/tail.parquet"));

        assertArrayEquals(slice(content, size - 500, 500), readAsync(object, size - 500, 500));
        assertEquals(1, store.fetches.get());
        assertArrayEquals(slice(content, size - 500, 500), readAsync(object, size - 500, 500));
        assertArrayEquals(slice(content, size - 500, 500), readBlocking(object, size - 500, 500));
        assertEquals("the tail is served from the cache", 1, store.fetches.get());
    }

    /** A read that overlaps cached pages makes one request, for its own range widened to whole pages. */
    public void testReadOverlappingCachedPagesIsOneRequest() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/ov.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/ov.parquet"));
        int page = SharedBytes.PAGE_SIZE;

        assertArrayEquals(slice(content, 0, 2 * page), readBlocking(object, 0, 2 * page));
        assertArrayEquals(slice(content, page, 3 * page), readBlocking(object, page, 3 * page));
        assertEquals(List.of(new Request(0, 2 * page), new Request(page, 3 * page)), store.requests);
        assertArrayEquals(slice(content, page, 3 * page), readBlocking(object, page, 3 * page));
        assertEquals("the third read is a hit", 2, store.fetches.get());
    }

    /**
     * A region evicted while a write into it is queued does not serve stale bytes: the write lands in a new region, and a range the
     * evicted region held is a miss that reads the store's bytes.
     */
    public void testRegionEvictedWhileItsFillIsQueuedIsAMissNotStaleBytes() throws Exception {
        DeterministicTaskQueue fills = new DeterministicTaskQueue();
        startCache(fills::scheduleNow);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/ev.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/ev.parquet"));

        assertArrayEquals(slice(content, 100, 1000), readBlocking(object, 100, 1000));
        fills.runAllRunnableTasks();
        assertArrayEquals(slice(content, 20_000, 1000), readBlocking(object, 20_000, 1000));
        assertTrue(fills.hasRunnableTasks());
        assertEquals(1, service.forceEvict(key -> true));
        fills.runAllRunnableTasks();

        int requests = store.fetches.get();
        assertArrayEquals(slice(content, 100, 1000), readBlocking(object, 100, 1000));
        assertEquals("the evicted range is a miss", requests + 1, store.fetches.get());
        assertArrayEquals(slice(content, 20_000, 1000), readBlocking(object, 20_000, 1000));
        assertEquals("the queued write landed in a new region", requests + 1, store.fetches.get());
    }

    public void testStreamIsServedFromCacheAndSharedWithRangeReads() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        int size = 3 * REGION_SIZE + 999;
        byte[] content = store.put("s3://bucket/c.ndjson", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/c.ndjson"));

        long start = 1000;
        long length = size - 2000;
        try (InputStream in = object.newStream(start, length)) {
            assertArrayEquals(slice(content, start, (int) length), in.readAllBytes());
        }
        assertEquals("the span touches three regions and is still one request, as without the cache", 1, store.fetches.get());

        try (InputStream in = object.newStream(start, length)) {
            assertArrayEquals(slice(content, start, (int) length), in.readAllBytes());
        }
        assertArrayEquals(slice(content, 2 * REGION_SIZE, 4096), readBlocking(object, 2 * REGION_SIZE, 4096));
        assertArrayEquals(slice(content, REGION_SIZE + 10, 300), readAsync(object, REGION_SIZE + 10, 300));
        assertEquals("a cached stream and range reads inside it reach no store", 1, store.fetches.get());
    }

    /**
     * A stream that starts inside a region, as a split of a text file does, still makes one request across the regions it spans. Read
     * again, it reaches no store, although nothing ever read the start of its first region.
     */
    public void testColdStreamStartingInsideARegionIsOneRequest() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        int size = 4 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/split.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/split.csv"));

        long start = REGION_SIZE / 2 + 5000;
        long length = 2 * REGION_SIZE;
        try (InputStream in = object.newStream(start, length)) {
            assertArrayEquals(slice(content, start, (int) length), in.readAllBytes());
        }
        assertEquals("one request, as without the cache", 1, store.fetches.get());
        try (InputStream in = object.newStream(start, length)) {
            assertArrayEquals(slice(content, start, (int) length), in.readAllBytes());
        }
        assertEquals("the second stream reached no store", 1, store.fetches.get());
    }

    /**
     * A reader that stops after a few kilobytes of a long cold stream, as a record-boundary probe does, fetches what it read: the
     * stream's request is the uncached one, and its bytes are pulled at the reader's pace. Read again, the same bytes reach no store.
     */
    public void testColdStreamReadBrieflyFetchesWhatItReads() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/probe.csv", 5 * REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/probe.csv"));

        try (InputStream in = object.newStream(0, 262_144)) {
            assertArrayEquals(slice(content, 0, 8192), in.readNBytes(8192));
        }
        assertEquals(List.of(new Request(0, 262_144)), store.requests);
        assertEquals("the bytes read and no more", 8192L, store.bytesRead.get());

        fills.runAll();
        try (InputStream in = object.newStream(0, 262_144)) {
            assertArrayEquals(slice(content, 0, 8192), in.readNBytes(8192));
        }
        assertEquals("the second read reached no store", 1, store.fetches.get());
        assertEquals(8192L, store.bytesRead.get());
    }

    /**
     * A probe that starts and stops inside pages reads the partial page before its first byte and the rest of the page it stops in,
     * so the pages are cached whole and the same probe run again reaches no store.
     */
    public void testColdProbeInsidePagesIsCachedWhole() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 4 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/probe.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/probe.csv"));

        long start = 1000;
        try (InputStream in = object.newStream(start, size - start)) {
            assertArrayEquals(slice(content, start, 8192), in.readNBytes(8192));
        }
        assertEquals(List.of(new Request(0, size)), store.requests);
        assertEquals("the head pad, the bytes read, and the rest of the last page", 12_288L, store.bytesRead.get());
        assertEquals(1000L + 3096L, (long) cache.counters().snapshot().get("stream_pad_bytes"));

        fills.runAll();
        try (InputStream in = object.newStream(start, size - start)) {
            assertArrayEquals(slice(content, start, 8192), in.readNBytes(8192));
        }
        assertEquals("the second probe reached no store", 1, store.fetches.get());
        assertEquals(12_288L, store.bytesRead.get());
    }

    /** A cold stream whose middle another read already cached reads through that part: one request, as without the cache. */
    public void testColdStreamAroundACachedPartIsOneRequest() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        int size = 3 * REGION_SIZE + 999;
        byte[] content = store.put("s3://bucket/m.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/m.csv"));

        assertArrayEquals(slice(content, REGION_SIZE + 8192, 4096), readAsync(object, REGION_SIZE + 8192, 4096));
        assertEquals(1, store.fetches.get());
        try (InputStream in = object.newStream(0, size)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertEquals("the stream made one request", 2, store.fetches.get());
        try (InputStream in = object.newStream(0, size)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertEquals("the second stream reached no store", 2, store.fetches.get());
    }

    /** A split of an object larger than the cache is cached when the split itself fits: the guard is on the span read. */
    public void testSplitOfAnObjectLargerThanTheCacheIsCached() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        int size = 2 * CACHE_SIZE;
        byte[] content = store.put("s3://bucket/big.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/big.csv"));

        long start = 4 * REGION_SIZE;
        long length = 2 * REGION_SIZE;
        try (InputStream in = object.newStream(start, length)) {
            assertArrayEquals(slice(content, start, (int) length), in.readAllBytes());
        }
        int afterFirst = store.fetches.get();
        try (InputStream in = object.newStream(start, length)) {
            assertArrayEquals(slice(content, start, (int) length), in.readAllBytes());
        }
        assertEquals("the second read of the split must not reach the store", afterFirst, store.fetches.get());
    }

    /** A blocking reader filling its own gap is woken by closing the storage object, as an uncached reader is. */
    public void testBlockingReaderIsWokenByClosingTheObject() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.blockStreams = true;
        store.put("s3://bucket/g.csv", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/g.csv"));

        AtomicReference<Exception> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        Thread reader = new Thread(() -> {
            try (InputStream in = object.newStream(0, REGION_SIZE)) {
                in.read(new byte[100]);
            } catch (Exception e) {
                failure.set(e);
            } finally {
                done.countDown();
            }
        });
        reader.start();
        assertTrue(store.streamParked.await(10, TimeUnit.SECONDS));
        object.close();
        assertTrue("the reader returns once the object is closed", done.await(10, TimeUnit.SECONDS));
        assertNotNull(failure.get());
        assertTrue(failure.get() instanceof IOException);
    }

    /**
     * Closing a stream from another thread aborts its request and wakes its reader, as cancelling an uncached stream does, and leaves
     * no heap reserved and nothing claimed in the cache.
     */
    public void testClosingAStreamFromAnotherThreadAbortsItsRequest() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.blockStreams = true;
        byte[] content = store.put("s3://bucket/h.csv", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/h.csv"));
        InputStream stream = object.newStream(0, REGION_SIZE);

        AtomicReference<Exception> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        Thread reader = new Thread(() -> {
            try {
                stream.read(new byte[100]);
            } catch (Exception e) {
                failure.set(e);
            } finally {
                done.countDown();
            }
        });
        reader.start();
        assertTrue(store.streamParked.await(10, TimeUnit.SECONDS));
        stream.close();
        assertTrue("the reader returns once its stream is closed", done.await(10, TimeUnit.SECONDS));
        assertTrue(failure.get() instanceof IOException);
        reader.join();
        assertEquals(0L, cache.streamHeapInUse());
        store.blockStreams = false;
        assertArrayEquals("nothing was left claimed", slice(content, 0, 100), readAsync(object, 0, 100));
    }

    /** A stream whose refill failed returns no bytes of the refill before it on the next read. */
    public void testReadAfterAFailedRefillReturnsNoStaleBytes() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/o.csv", 3 * REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/o.csv"));
        // The first region is cached already, so the stream's first refill makes no request and the one for the second region is
        // the stream's first.
        assertArrayEquals(slice(content, 0, REGION_SIZE), readBlocking(object, 0, REGION_SIZE));
        try (InputStream stream = object.newStream(0, content.length)) {
            byte[] first = stream.readNBytes(REGION_SIZE);
            assertArrayEquals(slice(content, 0, REGION_SIZE), first);
            store.failRequests = new IllegalStateException("unavailable");
            byte[] next = new byte[100];
            expectThrows(IllegalStateException.class, () -> stream.read(next, 0, next.length));
            expectThrows(IllegalStateException.class, () -> stream.read(next, 0, next.length));
            store.failRequests = null;
            assertEquals(next.length, stream.read(next, 0, next.length));
            assertArrayEquals("the stream resumes where the failed refill was", slice(content, REGION_SIZE, next.length), next);
        }
    }

    /**
     * The bypass of a warm stream reads only the bytes the stream holds: it reaches no store, as there is no connection to drain.
     */
    public void testWithoutResumeOfAWarmStreamReadsOnlyWhatItHolds() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        int size = 3 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/n.ndjson", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/n.ndjson"));
        try (InputStream in = object.newStream(0, size)) {
            in.readAllBytes();
        }
        assertEquals(1, store.fetches.get());
        try (InputStream in = object.newStream(0, size)) {
            assertArrayEquals(slice(content, 0, 100), in.readNBytes(100));
            InputStream bypass = ResumeBypassingStorageObject.withoutResume(object, in);
            assertArrayEquals("the first cache read holds its region", slice(content, 100, REGION_SIZE - 100), bypass.readAllBytes());
            assertEquals("the bypass reached no store", 1, store.fetches.get());
        }
    }

    /**
     * The bypass of a cold stream reads the rest of the stream's own request, as the bypass of an uncached stream does: no second
     * request, a fault there reaches the reader, and the bytes read through it are still cached.
     */
    public void testWithoutResumeOfAColdStreamReadsItsRequest() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 3 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/w.ndjson", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/w.ndjson"));
        try (InputStream in = object.newStream(0, size)) {
            assertArrayEquals(slice(content, 0, 100), in.readNBytes(100));
            InputStream bypass = ResumeBypassingStorageObject.withoutResume(object, in);
            assertArrayEquals(slice(content, 100, size - 100), bypass.readAllBytes());
        }
        assertEquals(List.of(new Request(0, size)), store.requests);
        fills.runAll();
        try (InputStream in = object.newStream(0, size)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertEquals("the bytes read through the bypass were cached", 1, store.fetches.get());

        // A fault in the bypass reaches the reader and opens no second request.
        store.put("s3://bucket/w2.ndjson", size, "v1");
        StorageObject faulty = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/w2.ndjson"));
        try (InputStream in = faulty.newStream(0, size)) {
            in.readNBytes(100);
            store.failAfterBytes = 5000;
            InputStream bypass = ResumeBypassingStorageObject.withoutResume(faulty, in);
            IOException e = expectThrows(IOException.class, bypass::readAllBytes);
            assertEquals("connection reset", e.getMessage());
        } finally {
            store.failAfterBytes = -1;
        }
        assertEquals(2, store.fetches.get());
    }

    /** A cold stream makes the uncached stream's one request and reads its bytes; once written behind, the same stream reads nothing. */
    public void testColdStreamIsTheUncachedRequestAndWarmStreamReadsNothing() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/t1.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t1.csv"));

        try (InputStream in = object.newStream()) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertEquals("the whole-object request an uncached stream makes", List.of(new Request(0, size, true)), store.requests);
        assertEquals((long) size, store.bytesRead.get());

        fills.runAll();
        try (InputStream in = object.newStream()) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertEquals("the warm stream reached no store", 1, store.fetches.get());
        assertEquals((long) size, store.bytesRead.get());
        Map<String, Long> counters = cache.counters().snapshot();
        assertEquals(1L, (long) counters.get("stream_requests"));
        assertEquals(1L, (long) counters.get("streams_without_request"));
        assertEquals((long) size, (long) counters.get("stream_bytes_from_cache"));
        assertEquals((long) size, (long) counters.get("stream_bytes_from_store"));
        assertEquals(0L, (long) counters.get("fills_refused_for_heap"));
        assertEquals(0L, cache.streamHeapInUse());
    }

    /**
     * A span that starts and ends inside pages is read with one request widened to whole pages, the most it reads beyond the uncached
     * stream: 1,808 bytes before the span and 2,992 after it. Read again, the span reaches no store, although the start of its first
     * region was never read.
     */
    public void testColdStreamInsidePagesReadsItsPadsOnce() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/t2.csv", size, "v1");
        StorageObject uncached = store.provider().newObject(StoragePath.of("s3://bucket/t2.csv"));
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t2.csv"));

        assertArrayEquals(slice(content, 10_000, 200_000), readSpan(uncached, 10_000, 200_000, 200_000, 4096, null));
        assertEquals(200_000L, store.bytesRead.get());
        store.requests.clear();
        store.bytesRead.set(0);

        assertArrayEquals(slice(content, 10_000, 200_000), readSpan(object, 10_000, 200_000, 200_000, 4096, null));
        assertEquals(List.of(new Request(8192, 204_800)), store.requests);
        assertEquals(204_800L, store.bytesRead.get());
        assertEquals(1808L + 2992L, (long) cache.counters().snapshot().get("stream_pad_bytes"));

        fills.runAll();
        int requests = store.requests.size();
        long bytes = store.bytesRead.get();
        assertArrayEquals(slice(content, 10_000, 200_000), readSpan(object, 10_000, 200_000, 200_000, 4096, null));
        assertEquals(requests, store.requests.size());
        assertEquals(bytes, store.bytesRead.get());
    }

    /**
     * The reading thread does no cache work: with a fill pool that never runs, a cold stream returns every byte with its one request
     * and the cache file is neither written nor read.
     */
    public void testColdStreamDoesNoCacheWorkOnTheReadingThread() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/t4.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t4.csv"));

        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, null));
        assertEquals(1, store.fetches.get());
        assertEquals("no cache file write", 0L, service.getStats().writeCount());
        assertEquals("no cache file read", 0L, service.getStats().readCount());
        assertFalse("the writes wait on the fill pool", fills.tasks.isEmpty());
    }

    /** A fill pool that rejects the writes costs the reader nothing: its bytes are not cached, and the heap they held is released. */
    public void testRejectedWritesAreDropped() throws Exception {
        startCache(command -> { throw new EsRejectedExecutionException("rejected"); });
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/t5.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t5.csv"));

        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, null));
        assertEquals(1, store.fetches.get());
        assertEquals((long) size, (long) cache.counters().snapshot().get("tee_bytes_dropped_rejected"));
        assertEquals(0L, cache.streamHeapInUse());
        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, null));
        assertEquals("nothing was cached, so the second stream makes its own request", 2, store.fetches.get());
    }

    /** With no heap for the chunks to be written, a stream passes its bytes on and caches none, at no cost to the reader. */
    public void testNoStreamHeapCachesNothing() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills, Long.MAX_VALUE, 0);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/t6.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t6.csv"));

        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, null));
        assertEquals(1, store.fetches.get());
        assertTrue(fills.tasks.isEmpty());
        assertEquals((long) size, (long) cache.counters().snapshot().get("tee_bytes_dropped_heap"));
        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, null));
        assertEquals("two requests, as without the cache", 2, store.fetches.get());
    }

    /**
     * A stream that drops a chunk caches nothing after it, so the cache holds a prefix of the span and the next stream's one request
     * reads only what is not cached. Were the chunks after the hole cached, that request would read them again from storage.
     */
    public void testStreamCachesNothingAfterADroppedChunk() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        AtomicInteger writes = new AtomicInteger();
        startCache(command -> {
            if (writes.incrementAndGet() == 2) {
                throw new EsRejectedExecutionException("rejected");
            }
            fills.execute(command);
        });
        FakeStore store = new FakeStore();
        int size = 5 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/t6b.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t6b.csv"));

        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, null));
        assertEquals("only the chunk before the refused one is written", 1, fills.tasks.size());
        fills.runAll();
        Map<String, Long> counters = cache.counters().snapshot();
        assertEquals((long) REGION_SIZE, (long) counters.get("fill_bytes"));
        assertEquals((long) size - REGION_SIZE, (long) counters.get("tee_bytes_dropped_rejected"));

        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, null));
        fills.runAll();
        assertEquals(List.of(new Request(0, size), new Request(REGION_SIZE, size - REGION_SIZE)), store.requests);
        counters = cache.counters().snapshot();
        assertEquals("no byte the cache held was read from storage again", 0L, (long) counters.get("tee_bytes_already_cached"));
        assertEquals((long) size, (long) counters.get("fill_bytes"));

        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, null));
        assertEquals("the third stream reached no store", 2, store.fetches.get());
    }

    /** Writes still queued when the cache closes fail on their own: the reader had its bytes, and the heap they held is released. */
    public void testWritesQueuedWhenTheCacheClosesAreDropped() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/t7.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t7.csv"));

        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, null));
        assertTrue(cache.streamHeapInUse() > 0);
        DatasetByteCache closed = cache;
        cache = null;
        closed.close();
        fills.runAll();
        assertEquals(0L, closed.streamHeapInUse());
        assertEquals((long) size, (long) closed.counters().snapshot().get("tee_bytes_dropped_write_failed"));
    }

    /** A stream whose span starts cached serves the cached prefix and makes one request from the first byte that is not cached. */
    public void testStreamServesItsCachedPrefixThenRequestsTheRest() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/t8.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t8.csv"));
        assertArrayEquals(slice(content, 0, 131_072), readBlocking(object, 0, 131_072));
        fills.runAll();
        store.requests.clear();
        store.bytesRead.set(0);

        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, null));
        assertEquals(List.of(new Request(131_072, 196_608)), store.requests);
        assertEquals(196_608L, store.bytesRead.get());
        assertEquals(131_072L, (long) cache.counters().snapshot().get("stream_bytes_from_cache"));
        assertEquals(1L, (long) cache.counters().snapshot().get("stream_switches_to_store"));
    }

    /**
     * Once a stream has switched to its request it stays on it: cached bytes after the first gap come from the request too, never
     * from a second one.
     */
    public void testStreamSwitchesToItsRequestOnce() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/t9.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t9.csv"));
        readBlocking(object, 0, 65_536);
        readBlocking(object, 131_072, 65_536);
        fills.runAll();
        store.requests.clear();

        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, null));
        assertEquals(List.of(new Request(65_536, 262_144)), store.requests);
        fills.runAll();
        assertEquals(
            "the cached region after the gap was read again and its write skipped",
            65_536L,
            (long) cache.counters().snapshot().get("tee_bytes_already_cached")
        );
    }

    /** A warm stream whose regions are evicted under it makes one request, from where it is, and falls back to nothing else. */
    public void testWarmStreamEvictedUnderItMakesOneRequest() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/t10.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t10.csv"));
        readSpan(object, 0, size, size, 70_000, null);
        fills.runAll();
        store.requests.clear();

        try (InputStream in = object.newStream(0, size)) {
            assertArrayEquals(slice(content, 0, REGION_SIZE), in.readNBytes(REGION_SIZE));
            assertTrue(service.forceEvict(k -> true) > 0);
            assertArrayEquals(slice(content, REGION_SIZE, size - REGION_SIZE), in.readAllBytes());
        }
        assertEquals(List.of(new Request(REGION_SIZE, size - REGION_SIZE)), store.requests);
        assertEquals(0L, (long) cache.counters().snapshot().get("fills_refused_for_heap"));
    }

    /** A cold stream whose regions are evicted while it reads carries on with its one request. */
    public void testColdStreamEvictedUnderItKeepsItsRequest() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/t11.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t11.csv"));
        assertArrayEquals(content, readSpan(object, 0, size, size, 10_000, () -> {
            fills.runAll();
            service.forceEvict(k -> true);
        }));
        assertEquals(1, store.fetches.get());
        fills.runAll();
        assertEquals(0L, cache.streamHeapInUse());
    }

    /**
     * A stream does not wait for another reader's fetch of its bytes: with an async read's request in flight, the stream reads the
     * range with its own request, as it would without the cache, and caches it; the async read's write behind it is then skipped.
     */
    public void testStreamDoesNotWaitForAnotherReadersFill() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        store.parkAsync = true;
        byte[] content = store.put("s3://bucket/t12.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t12.parquet"));

        PlainActionFuture<DirectReadBuffer> async = new PlainActionFuture<>();
        object.startReadBytesAsync(0, REGION_SIZE, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, async);
        fills.runAll();
        assertEquals("the async read's request is in flight", 1, store.parked.size());

        assertArrayEquals(content, readSpan(object, 0, REGION_SIZE, REGION_SIZE, 10_000, null));
        assertFalse(async.isDone());
        assertEquals("the stream's own request; the async read's is still parked", 1, store.fetches.get());
        fills.runAll();
        assertEquals((long) REGION_SIZE, cache.counters().fillBytes.sum());

        store.parkAsync = false;
        store.parked.remove(0).accept(null);
        fills.runAll();
        assertArrayEquals(content, bytes(async.actionGet(10, TimeUnit.SECONDS)));
        assertEquals("the async read's write found the range cached", (long) REGION_SIZE, cache.counters().fillBytes.sum());
        assertEquals(0L, cache.streamHeapInUse());
        assertEquals(0L, cache.fillHeapInUse());
    }

    /** A store failure in the middle of a cold stream reaches the reader as it is, after the one request an uncached stream makes. */
    public void testStoreFailureMidStreamReachesTheReader() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        store.put("s3://bucket/t14.csv", size, "v1");
        StorageObject uncached = store.provider().newObject(StoragePath.of("s3://bucket/t14.csv"));
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/t14.csv"));
        store.failAfterBytes = 100_000;
        try {
            IOException plain = expectThrows(IOException.class, () -> readSpan(uncached, 0, size, size, 10_000, null));
            IOException cached = expectThrows(IOException.class, () -> readSpan(object, 0, size, size, 10_000, null));
            assertEquals(plain.getMessage(), cached.getMessage());
        } finally {
            store.failAfterBytes = -1;
        }
        assertEquals("one request each", 2, store.fetches.get());
        fills.runAll();
        assertEquals(0L, cache.streamHeapInUse());
    }

    /**
     * A file read as consecutive splits starting at record boundaries inside regions, cold in any order and then warm, makes no storage
     * request at all the second time.
     */
    public void testSplitsReadOnOneNodeAreWarmEverywhere() throws Exception {
        assertSplitsAreWarmEverywhere(REGION_SIZE, 10_000);
    }

    /** As above at the default region size, where a split's chunks end inside their regions and several chunks write one region. */
    public void testSplitsReadOnOneNodeAreWarmEverywhereWithProductionRegions() throws Exception {
        assertSplitsAreWarmEverywhere(PRODUCTION_REGION_SIZE, 70_000);
    }

    private void assertSplitsAreWarmEverywhere(int regionSize, int maxRead) throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills, Long.MAX_VALUE, Long.MAX_VALUE, regionSize);
        FakeStore store = new FakeStore();
        int size = 6 * regionSize + 123;
        byte[] content = store.put("s3://bucket/splits.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/splits.csv"));
        // Split boundaries a little past each stride offset, as the record-boundary probe finds them.
        List<Long> boundaries = new ArrayList<>();
        boundaries.add(0L);
        for (long stride = 3L * regionSize / 2; stride < size - 1000; stride += 3L * regionSize / 2) {
            boundaries.add(stride + between(1, 999));
        }
        boundaries.add((long) size);
        List<Integer> order = new ArrayList<>();
        for (int i = 0; i + 1 < boundaries.size(); i++) {
            order.add(i);
        }
        Collections.shuffle(order, random());
        for (int i : order) {
            long start = boundaries.get(i);
            long length = boundaries.get(i + 1) - start;
            assertArrayEquals(slice(content, start, (int) length), readSpan(object, start, length, length, maxRead, null));
            if (randomBoolean()) {
                fills.runAll();
            }
        }
        assertEquals("one request per split", order.size(), store.fetches.get());
        fills.runAll();

        int coldRequests = store.fetches.get();
        long coldBytes = store.bytesRead.get();
        for (int i = 0; i + 1 < boundaries.size(); i++) {
            long start = boundaries.get(i);
            long length = boundaries.get(i + 1) - start;
            assertArrayEquals(slice(content, start, (int) length), readSpan(object, start, length, length, maxRead, null));
        }
        assertEquals("the warm pass made no request", coldRequests, store.fetches.get());
        assertEquals(coldBytes, store.bytesRead.get());
        assertEquals(0L, cache.streamHeapInUse());
    }

    /**
     * A split that starts inside a region, read cold on its own with nothing ever reading the start of that region (the split before it
     * ran on another node, say), is read warm from the cache with no storage request: the cache serves cached bytes wherever they sit
     * in their region.
     */
    public void testSplitStartingMidRegionIsWarmWithoutTheSplitBeforeIt() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 4 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/alone.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/alone.csv"));
        long start = REGION_SIZE + 10_000;
        long length = 2L * REGION_SIZE;
        assertArrayEquals(slice(content, start, (int) length), readSpan(object, start, length, length, 10_000, null));
        assertEquals(List.of(new Request(REGION_SIZE + 8192, length + 1808 + 2288)), store.requests);
        fills.runAll();

        assertArrayEquals(slice(content, start, (int) length), readSpan(object, start, length, length, 10_000, null));
        assertEquals("the warm split reached no store", 1, store.fetches.get());
        assertEquals(0L, (long) cache.counters().snapshot().get("tee_bytes_already_cached"));
    }

    /**
     * A query that stops early, as one with a {@code LIMIT} does, aborts the split before split k from another thread before that split
     * reaches k's start, and split k is read whole. Run again, split k reaches no store although the start of the region it begins in
     * was never cached, and the bytes the aborted split had read are cached too.
     */
    public void testSplitAfterASplitAbortedEarlyIsWarm() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 5 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/limit.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/limit.csv"));
        long boundary = 2L * REGION_SIZE + 5_000;

        InputStream before = object.newStream(0, boundary);
        assertArrayEquals(slice(content, 0, 20_000), before.readNBytes(20_000));
        abortOnAnotherThread(object, before);
        // The reader's own close after the abort, as the parsing coordinator's is: it finds the stream closed.
        before.close();
        long length = size - boundary;
        assertArrayEquals(slice(content, boundary, (int) length), readSpan(object, boundary, length, length, 10_000, null));
        fills.runAll();
        int requests = store.fetches.get();
        assertEquals(2, requests);

        assertArrayEquals(slice(content, boundary, (int) length), readSpan(object, boundary, length, length, 10_000, null));
        assertEquals("the warm split reached no store", requests, store.fetches.get());
        assertArrayEquals(slice(content, 0, 16_384), readSpan(object, 0, boundary, 16_384, 4096, null));
        assertEquals("the whole pages the aborted split read were cached", requests, store.fetches.get());
        assertEquals(0L, cache.streamHeapInUse());
    }

    /**
     * A stream closed from another thread, a cancelled query's say, caches what its reader read, whether the reader was between reads
     * or blocked inside one: the whole pages read reach no store again. The partial page the reader stopped in is dropped, and counted.
     */
    public void testStreamClosedFromAnotherThreadCachesWhatItRead() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/cancel.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/cancel.csv"));

        // Between reads: the closing thread writes the chunk.
        InputStream idle = object.newStream(0, size);
        assertArrayEquals(slice(content, 0, 100_000), idle.readNBytes(100_000));
        abortOnAnotherThread(object, idle);
        assertEquals(100_000L - 98_304L, (long) cache.counters().snapshot().get("tee_bytes_dropped_partial_page"));
        fills.runAll();
        assertEquals(0L, cache.streamHeapInUse());
        assertArrayEquals(slice(content, 0, 98_304), readSpan(object, 0, size, 98_304, 10_000, null));
        assertEquals("the whole pages read were cached", 1, store.fetches.get());

        // Blocked in a read: the reader writes the chunk as it leaves the read the close woke it from.
        store.put("s3://bucket/cancel2.csv", size, "v1");
        byte[] content2 = store.contents.get("s3://bucket/cancel2.csv");
        StorageObject object2 = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/cancel2.csv"));
        store.parkAfterBytes = 150_000;
        InputStream blocked = object2.newStream(0, size);
        AtomicReference<Exception> failure = new AtomicReference<>();
        AtomicReference<byte[]> got = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            try {
                got.set(blocked.readNBytes(150_000));
                blocked.read(new byte[10_000]);
            } catch (Exception e) {
                failure.set(e);
            }
        });
        reader.start();
        assertTrue(store.streamParked.await(10, TimeUnit.SECONDS));
        blocked.close();
        reader.join(10_000);
        assertFalse(reader.isAlive());
        assertTrue(String.valueOf(failure.get()), failure.get() instanceof IOException);
        assertArrayEquals(slice(content2, 0, 150_000), got.get());
        store.parkAfterBytes = -1;
        fills.runAll();
        assertEquals(0L, cache.streamHeapInUse());
        assertArrayEquals(slice(content2, 0, 147_456), readSpan(object2, 0, size, 147_456, 10_000, null));
        assertEquals("the whole pages read were cached", 2, store.fetches.get());
    }

    /**
     * A stream whose request failed in the middle of a read does not read that request again for a page pad when its reader closes it:
     * on a real connection that read could wait out another socket timeout. The whole pages read before the failure are still cached.
     */
    public void testFailedRequestIsNotReadAgainForAPagePad() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/fail.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/fail.csv"));
        store.failAfterBytes = 10_000;
        try (InputStream in = object.newStream(0, size)) {
            assertArrayEquals(slice(content, 0, 10_000), in.readNBytes(10_000));
            expectThrows(IOException.class, () -> in.read(new byte[100]));
        } finally {
            store.failAfterBytes = -1;
        }
        assertEquals("the failed request was not read again", 0, store.readsAfterFailure.get());
        assertEquals(1, store.fetches.get());
        fills.runAll();
        assertEquals(0L, cache.streamHeapInUse());
        assertArrayEquals(slice(content, 0, 8192), readSpan(object, 0, size, 8192, 4096, null));
        assertEquals(1, store.fetches.get());
    }

    /** A stream whose request failed while reading the page before its first byte opens no second request when it is read again. */
    public void testFailedHeadPadOpensNoSecondRequest() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        store.put("s3://bucket/head.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/head.csv"));
        store.failAfterBytes = 500;
        try (InputStream in = object.newStream(1000, size - 1000)) {
            expectThrows(IOException.class, () -> in.read(new byte[100]));
            expectThrows(IOException.class, () -> in.read(new byte[100]));
        } finally {
            store.failAfterBytes = -1;
        }
        assertEquals("one request", 1, store.fetches.get());
        assertEquals(0L, (long) cache.counters().snapshot().get("streams_without_request"));
        assertEquals(0L, cache.streamHeapInUse());
    }

    /**
     * With the retry layer under the cache, as in production, a connection dropped in the middle of a cold stream is resumed by that
     * layer as it is without the cache: the same requests, the same bytes save the page pads, and a copy written behind that is byte for
     * byte the object's, so the warm read reaches no store.
     */
    public void testStreamResumedByTheRetryLayerIsCachedExactly() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        byte[] content = store.put("s3://bucket/retry.csv", size, "v1");
        StoragePath path = StoragePath.of("s3://bucket/retry.csv");
        StorageObject uncached = store.retryingProvider().newObject(path);
        StorageObject cached = cache.wrap(store.retryingProvider()).newObject(path);
        long start = 10_000;
        long length = 300_000;
        store.failAfterBytes = 100_001;
        try {
            store.faultsLeft.set(1);
            assertArrayEquals(slice(content, start, (int) length), readSpan(uncached, start, length, length, 10_000, null));
            int uncachedRequests = store.fetches.get();
            long uncachedBytes = store.bytesRead.get();
            assertEquals("the retry layer resumed once", 2, uncachedRequests);

            store.faultsLeft.set(1);
            assertArrayEquals(slice(content, start, (int) length), readSpan(cached, start, length, length, 10_000, null));
            assertEquals("the same requests as without the cache", uncachedRequests, store.fetches.get() - uncachedRequests);
            long cachedBytes = store.bytesRead.get() - uncachedBytes;
            assertTrue(cachedBytes + " > " + uncachedBytes, cachedBytes <= uncachedBytes + MAX_PAD_BYTES);
        } finally {
            store.failAfterBytes = -1;
        }
        fills.runAll();
        int requests = store.fetches.get();
        assertArrayEquals(slice(content, start, (int) length), readSpan(cached, start, length, length, 10_000, null));
        assertEquals("the warm read reached no store", requests, store.fetches.get());
        assertEquals(0L, cache.streamHeapInUse());
    }

    /**
     * A gzip object read through the decompressing layer over the cache, as a compressed text file is: one request cold, the decoded
     * bytes are the file's, and the warm read reaches no store.
     */
    public void testGzipObjectReadThroughTheCacheIsWarmTheSecondTime() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        byte[] plain = randomAlphaOfLength(400_000).getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (GZIPOutputStream out = new GZIPOutputStream(compressed)) {
            out.write(plain);
        }
        store.putBytes("s3://bucket/z.csv.gz", compressed.toByteArray(), "v1");
        StorageObject raw = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/z.csv.gz"));
        StorageObject object = new DecompressingStorageObject(raw, new GzipDecompressionCodec());

        try (InputStream in = object.newStream()) {
            assertArrayEquals(plain, in.readAllBytes());
        }
        assertEquals(1, store.fetches.get());
        fills.runAll();
        try (InputStream in = object.newStream()) {
            assertArrayEquals(plain, in.readAllBytes());
        }
        assertEquals("the warm read reached no store", 1, store.fetches.get());
        assertEquals(0L, cache.streamHeapInUse());
    }

    /**
     * A reader moved to another thread between reads, as a drain parked on a full buffer is resumed on whichever pool thread is free,
     * closes its stream there as it would on one thread: the rest of the page it stopped in is read and cached whole. An abort from
     * another thread, or closing the object, is a cancel and reads nothing more.
     */
    public void testStreamClosedAfterAHandOffCachesItsLastPage() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 327_680;
        int read = 100_000;
        int pageEnd = 102_400;

        byte[] content = store.put("s3://bucket/handoff.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/handoff.csv"));
        InputStream stream = object.newStream(0, size);
        onAnotherThread(() -> assertArrayEquals(slice(content, 0, read), stream.readNBytes(read)));
        onAnotherThread(stream::close);
        Map<String, Long> counters = cache.counters().snapshot();
        assertEquals("the page was read to its end", pageEnd - read, (long) counters.get("stream_pad_bytes"));
        assertEquals(0L, (long) counters.get("tee_bytes_dropped_partial_page"));
        assertEquals(pageEnd, store.bytesRead.get());
        fills.runAll();
        assertEquals(0L, cache.streamHeapInUse());
        assertArrayEquals(slice(content, 0, pageEnd), readSpan(object, 0, size, pageEnd, 10_000, null));
        assertEquals("the page the reader stopped in was cached whole", 1, store.fetches.get());

        // Aborted from another thread: nothing more is read, and the partial page is dropped.
        byte[] aborted = store.put("s3://bucket/aborted.csv", size, "v1");
        StorageObject abortedObject = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/aborted.csv"));
        InputStream abortedStream = abortedObject.newStream(0, size);
        assertArrayEquals(slice(aborted, 0, read), abortedStream.readNBytes(read));
        abortOnAnotherThread(abortedObject, abortedStream);
        abortedStream.close();
        counters = cache.counters().snapshot();
        assertEquals("an abort reads no pad", pageEnd - read, (long) counters.get("stream_pad_bytes"));
        assertEquals((long) read - 98_304, (long) counters.get("tee_bytes_dropped_partial_page"));

        // The object closed from another thread: a cancel too.
        store.put("s3://bucket/closed.csv", size, "v1");
        StorageObject closedObject = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/closed.csv"));
        InputStream closedStream = closedObject.newStream(0, size);
        closedStream.readNBytes(read);
        onAnotherThread(closedObject::close);
        expectThrows(IOException.class, () -> closedStream.read(new byte[10]));
        closedStream.close();
        counters = cache.counters().snapshot();
        assertEquals("closing the object reads no pad", pageEnd - read, (long) counters.get("stream_pad_bytes"));
        assertEquals(2L * (read - 98_304), (long) counters.get("tee_bytes_dropped_partial_page"));
        assertEquals(pageEnd + 2L * read, store.bytesRead.get());
        fills.runAll();
        assertEquals(0L, cache.streamHeapInUse());
        assertEquals(0, cache.streamChunksOut());
    }

    /**
     * Races the close of cached streams against their reads, with a real fill pool of several threads writing behind them: reads in
     * cache mode, in store mode and through the store bypass, against a close on the reading thread, a close or an abort from another
     * thread, two closers at once, and closing the object, each landing at a random point of the read, a switch to store mode included.
     * Every byte a reader gets is the object's; every byte read again afterwards, much of it from the cache, is the object's; the heap
     * the streams reserved is returned; and the chunk pool's assertions see no chunk returned twice or used after it was returned.
     * Every few handshakes a thread parks between writing its own flag and reading the other's, which a race lands in far more often
     * than the few instructions it is without the pause: an edit that reads before it writes there leaks or reuses a chunk.
     */
    public void testStreamCloseRacesItsReadsWithAConcurrentFillPool() throws Exception {
        ThreadPool pool = new TestThreadPool(getTestName());
        try {
            startCache(pool.executor(ThreadPool.Names.GENERIC));
            AtomicInteger handshakes = new AtomicInteger();
            cache.streamHandshakeHook(() -> {
                if (handshakes.incrementAndGet() % 16 == 0) {
                    LockSupport.parkNanos(20_000);
                }
            });
            FakeStore store = new FakeStore();
            store.yieldInReads = true;
            int objects = 4;
            List<String> paths = new ArrayList<>();
            List<byte[]> contents = new ArrayList<>();
            for (int i = 0; i < objects; i++) {
                String path = "s3://bucket/race-" + i + ".csv";
                paths.add(path);
                contents.add(store.put(path, between(REGION_SIZE / 2, 3 * REGION_SIZE + 5_000), "v1"));
            }
            Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
            int rounds = between(10, 25);
            for (int round = 0; round < rounds; round++) {
                List<Thread> threads = new ArrayList<>();
                int readers = between(2, 6);
                for (int r = 0; r < readers; r++) {
                    int which = between(0, objects - 1);
                    threads.addAll(raceOneStream(store, paths.get(which), contents.get(which), failures));
                }
                for (Thread thread : threads) {
                    thread.start();
                }
                for (Thread thread : threads) {
                    thread.join(30_000);
                    assertFalse("a reader or closer is stuck", thread.isAlive());
                }
                assertNull(String.valueOf(failures.peek()), failures.peek());
                assertBusy(() -> {
                    assertEquals(0L, cache.streamHeapInUse());
                    assertEquals(0, cache.streamChunksOut());
                });
                for (int i = 0; i < objects; i++) {
                    StorageObject fresh = cache.wrap(store.provider()).newObject(StoragePath.of(paths.get(i)));
                    byte[] content = contents.get(i);
                    assertArrayEquals(content, readSpan(fresh, 0, content.length, content.length, between(1, 70_000), null));
                }
            }
            assertBusy(() -> {
                assertEquals(0L, cache.streamHeapInUse());
                assertEquals(0, cache.streamChunksOut());
            });
        } finally {
            terminate(pool);
        }
    }

    /** How a raced stream is closed. */
    private enum Close {
        /** By its reader, on its own thread, where it stops. */
        OWN,
        /** By another thread with a plain close, at a random point of the read. */
        FOREIGN,
        /** Aborted by another thread. */
        ABORT,
        /** By two other threads at once, a close and an abort. */
        TWO_CLOSERS,
        /** Its object closed by another thread. */
        OBJECT
    }

    /**
     * A reader of a random span of one object, and the threads that close its stream. The reader checks every byte it gets and closes
     * its stream when it is done, as a parser does, which a close from another thread may already have done.
     */
    private List<Thread> raceOneStream(FakeStore store, String path, byte[] content, Queue<Throwable> failures) throws IOException {
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of(path));
        int start = between(0, content.length - 1);
        int length = between(1, content.length - start);
        Close close = randomFrom(Close.values());
        int stopAt = between(0, length);
        int closeAt = between(0, length);
        // Byte-at-a-time reads make the most handshakes; they are kept to short spans so a round stays short.
        int maxRead = length <= 5_000 ? randomFrom(1, 100, 4096) : randomFrom(100, 4096, 10_000, 70_000);
        int bypassAt = randomBoolean() ? between(0, length) : Integer.MAX_VALUE;
        int yields = between(0, 50);
        InputStream stream = object.newStream(start, length);
        AtomicLong progress = new AtomicLong();
        AtomicBoolean closing = new AtomicBoolean();
        List<Thread> threads = new ArrayList<>();
        threads.add(new Thread(() -> {
            ByteArrayOutputStream got = new ByteArrayOutputStream();
            try {
                InputStream source = stream;
                byte[] buffer = new byte[maxRead];
                while (got.size() < length && (close != Close.OWN || got.size() < stopAt)) {
                    if (source == stream && got.size() >= bypassAt) {
                        source = ResumeBypassingStorageObject.withoutResume(object, stream);
                    }
                    int n = source.read(buffer, 0, Math.min(maxRead, length - got.size()));
                    if (n < 0) {
                        break;
                    }
                    got.write(buffer, 0, n);
                    progress.set(got.size());
                }
            } catch (IOException e) {
                if (closing.get() == false) {
                    failures.add(e);
                }
            } catch (Throwable t) {
                failures.add(t);
            } finally {
                progress.set(Long.MAX_VALUE);
                try {
                    stream.close();
                } catch (Throwable t) {
                    failures.add(t);
                }
            }
            byte[] bytes = got.toByteArray();
            if (Arrays.equals(slice(content, start, bytes.length), bytes) == false) {
                failures.add(new AssertionError("wrong bytes from [" + path + "] at [" + start + "], " + bytes.length + " long"));
            }
        }));
        int closers = switch (close) {
            case OWN -> 0;
            case FOREIGN, ABORT, OBJECT -> 1;
            case TWO_CLOSERS -> 2;
        };
        for (int c = 0; c < closers; c++) {
            boolean abort = close == Close.ABORT || (close == Close.TWO_CLOSERS && c == 1);
            threads.add(new Thread(() -> {
                while (progress.get() < closeAt) {
                    Thread.onSpinWait();
                }
                for (int y = 0; y < yields; y++) {
                    Thread.yield();
                }
                closing.set(true);
                try {
                    if (close == Close.OBJECT) {
                        object.close();
                    } else if (abort) {
                        object.abortStream(stream);
                    } else {
                        stream.close();
                    }
                } catch (Throwable t) {
                    failures.add(t);
                }
            }));
        }
        return threads;
    }

    /** Runs {@code action} on a new thread and waits for it, so the stream it touches is used by a thread other than the test's. */
    private static void onAnotherThread(CheckedRunnable<Exception> action) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(() -> {
            try {
                action.run();
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        thread.start();
        thread.join(10_000);
        assertFalse(thread.isAlive());
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
    }

    /** Aborts {@code stream} from a thread other than its reader's, as a cancelled query does, and waits for the abort to return. */
    private static void abortOnAnotherThread(StorageObject object, InputStream stream) throws Exception {
        AtomicReference<Exception> failure = new AtomicReference<>();
        Thread closer = new Thread(() -> {
            try {
                object.abortStream(stream);
            } catch (Exception e) {
                failure.set(e);
            }
        });
        closer.start();
        closer.join(10_000);
        assertFalse(closer.isAlive());
        assertNull(failure.get());
    }

    /**
     * The differential test of the cache's acceptance bar for streams: for random spans, read sizes, early closes, ranges cached
     * beforehand and an eviction in the middle of the read, the same reads are made on the bare store and through the cache, and the
     * cached stream must return the same bytes, make no more requests, and transfer no more bytes than the uncached one save the page
     * pads of the one request it opens; and once a span has been read whole, reading it again must reach no store at all. Every
     * scenario is checked against every property and the violations are reported together, so a run says which properties hold.
     */
    public void testStreamsReadNoMoreThanUncachedAndWarmStreamsReadNothing() throws Exception {
        assertStreamsMatchUncached(REGION_SIZE, between(20, 40), 1, 100, 4096, 10_000, 70_000, 300_000);
    }

    /**
     * As above at the default region size: chunks end inside their regions, several chunks write one region, and a warm read is served
     * a chunk at a time from within a region.
     */
    public void testStreamsReadNoMoreThanUncachedAndWarmStreamsReadNothingWithProductionRegions() throws Exception {
        assertStreamsMatchUncached(PRODUCTION_REGION_SIZE, between(6, 10), 4096, 70_000, 300_000, 1_000_000);
    }

    private void assertStreamsMatchUncached(int regionSize, int scenarios, int... readSizes) throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills, Long.MAX_VALUE, Long.MAX_VALUE, regionSize);
        FakeStore store = new FakeStore();
        Map<String, String> violations = new TreeMap<>();
        for (int i = 0; i < scenarios; i++) {
            String path = "s3://bucket/diff-" + i + ".csv";
            int maxSize = regionSize == REGION_SIZE ? 5 * regionSize : 2 * regionSize;
            int size = between(1, maxSize + 3 * SharedBytes.PAGE_SIZE);
            byte[] content = store.put(path, size, "v1");
            StorageObject uncached = store.provider().newObject(StoragePath.of(path));
            StorageObject cached = cache.wrap(store.provider()).newObject(StoragePath.of(path));
            long start = randomLongBetween(0, size - 1);
            long length = randomLongBetween(1, size - start);
            long stopAfter = randomBoolean() ? length : randomLongBetween(0, length);
            int maxRead = readSizes[between(0, readSizes.length - 1)];
            boolean evict = rarely();
            StringBuilder preCached = new StringBuilder();
            for (int c = between(0, 2); c > 0; c--) {
                long p = randomLongBetween(0, size - 1);
                int l = (int) randomLongBetween(1, Math.min(size - p, 2L * regionSize));
                readBlocking(cached, p, l);
                preCached.append('[').append(p).append(", ").append(p + l).append(')');
            }
            fills.runAll();
            String scenario = "size="
                + size
                + " span=["
                + start
                + ", "
                + (start + length)
                + ") stopAfter="
                + stopAfter
                + " maxRead="
                + maxRead
                + " evict="
                + evict
                + " preCached="
                + preCached;

            int requestsBefore = store.fetches.get();
            long bytesBefore = store.bytesRead.get();
            byte[] expected = slice(content, start, (int) stopAfter);
            assertArrayEquals(scenario, expected, readSpan(uncached, start, length, stopAfter, maxRead, null));
            int uncachedRequests = store.fetches.get() - requestsBefore;
            long uncachedBytes = store.bytesRead.get() - bytesBefore;

            long refusedBefore = cache.counters().fillsRefusedForHeap.sum();
            requestsBefore = store.fetches.get();
            bytesBefore = store.bytesRead.get();
            byte[] got;
            try {
                got = readSpan(cached, start, length, stopAfter, maxRead, evict ? () -> service.forceEvict(k -> true) : null);
            } catch (Exception e) {
                violations.putIfAbsent("cached stream failed", scenario + ": " + e);
                continue;
            }
            int cachedRequests = store.fetches.get() - requestsBefore;
            long cachedBytes = store.bytesRead.get() - bytesBefore;
            if (Arrays.equals(expected, got) == false) {
                violations.putIfAbsent("content differs", scenario);
            }
            if (cachedRequests > uncachedRequests) {
                violations.putIfAbsent("more requests than uncached", scenario + ": " + cachedRequests + " > " + uncachedRequests);
            }
            long allowedBytes = uncachedBytes + (long) MAX_PAD_BYTES * cachedRequests;
            if (cachedBytes > allowedBytes) {
                violations.putIfAbsent(
                    "more bytes than uncached plus pads",
                    scenario + ": " + cachedBytes + " > " + uncachedBytes + " + pads " + (allowedBytes - uncachedBytes)
                );
            }
            if (cache.counters().fillsRefusedForHeap.sum() != refusedBefore) {
                violations.putIfAbsent("a stream fell back to a second request", scenario);
            }

            // Read the span whole once, then again: the second read must reach no store, whatever was read of its first region before.
            fills.runAll();
            readSpan(cached, start, length, length, maxRead, null);
            fills.runAll();
            requestsBefore = store.fetches.get();
            bytesBefore = store.bytesRead.get();
            byte[] warm = readSpan(cached, start, length, length, maxRead, null);
            if (Arrays.equals(slice(content, start, (int) length), warm) == false) {
                violations.putIfAbsent("warm content differs", scenario);
            }
            if (store.fetches.get() != requestsBefore) {
                violations.putIfAbsent("warm stream made a request", scenario + ": " + (store.fetches.get() - requestsBefore));
            }
            if (store.bytesRead.get() != bytesBefore) {
                violations.putIfAbsent("warm stream read store bytes", scenario + ": " + (store.bytesRead.get() - bytesBefore));
            }
        }
        fills.runAll();
        if (cache.streamHeapInUse() != 0) {
            violations.put("stream heap still reserved", Long.toString(cache.streamHeapInUse()));
        }
        assertTrue("violated: " + violations, violations.isEmpty());
    }

    /** The most bytes the page pads of one stream request may add: a partial page before the span and one after it. */
    private static final int MAX_PAD_BYTES = 2 * (SharedBytes.PAGE_SIZE - 1);

    /**
     * Reads {@code [start, start + length)} through a stream in reads of at most {@code maxRead} bytes, stopping and closing the stream
     * after {@code stopAfter} bytes, and runs {@code midway} once half of them are read.
     */
    private static byte[] readSpan(StorageObject object, long start, long length, long stopAfter, int maxRead, Runnable midway)
        throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (InputStream in = object.newStream(start, length)) {
            byte[] buffer = new byte[maxRead];
            boolean ran = false;
            while (out.size() < stopAfter) {
                int n = in.read(buffer, 0, (int) Math.min(maxRead, stopAfter - out.size()));
                if (n < 0) {
                    break;
                }
                out.write(buffer, 0, n);
                if (midway != null && ran == false && out.size() >= stopAfter / 2) {
                    midway.run();
                    ran = true;
                }
            }
        }
        return out.toByteArray();
    }

    /** A fill pool the test runs by hand, so it decides when the cache's background work happens, or that it never does. */
    private static final class ManualExecutor implements Executor {
        final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();

        @Override
        public void execute(Runnable command) {
            tasks.add(command);
        }

        void runAll() {
            Runnable task;
            while ((task = tasks.poll()) != null) {
                task.run();
            }
        }
    }

    /**
     * An abort through the wrappers a query reads through (the range view of a split, the per-query budget, the cache) reaches the
     * cache as an abort: the stream reads no page pad, the request is aborted rather than closed, and the permit is released.
     */
    public void testAbortThroughTheProductionWrappersReadsNoPagePad() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 4 * REGION_SIZE;
        store.put("s3://bucket/ab.csv", size, "v1");
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(1, 50L, null);
        StorageObject budgeted = new QueryBudgetedStorageProvider(cache.wrap(store.provider()), budget).newObject(
            StoragePath.of("s3://bucket/ab.csv")
        );
        // A span that starts and ends inside pages.
        RangeStorageObject range = new RangeStorageObject(budgeted, 1000, 3 * SharedBytes.PAGE_SIZE + 500);

        InputStream stream = range.newStream();
        assertEquals(5000, stream.readNBytes(5000).length);
        long padBytes = cache.counters().streamPadBytes.sum();
        assertEquals("the head pad", 1000L, padBytes);
        long bytesRead = store.bytesRead.get();
        assertEquals(1, budget.inFlight());

        range.abortStream(stream);
        assertEquals("no page pad after an abort", padBytes, cache.counters().streamPadBytes.sum());
        assertEquals("the store delivered nothing after the abort", bytesRead, store.bytesRead.get());
        assertEquals("the request was aborted, not closed", 1, store.aborts.get());
        assertEquals(0, budget.inFlight());
        fills.runAll();
        assertEquals(0, cache.streamChunksOut());
    }

    /** A stream whose chunk write failed caches nothing more of its span, and a later stream requests the span from its start. */
    public void testStreamCachesNothingAfterAFailedWrite() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 3 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/wf.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/wf.csv"));
        AtomicBoolean failNext = new AtomicBoolean(true);
        cache.cacheWriteHook(() -> {
            if (failNext.getAndSet(false)) {
                throw new UncheckedIOException(new IOException("disk failed"));
            }
        });

        try (InputStream in = object.newStream(0, size)) {
            byte[] buffer = new byte[REGION_SIZE];
            for (int i = 0; i < 3; i++) {
                assertEquals(REGION_SIZE, in.readNBytes(buffer, 0, REGION_SIZE));
                assertArrayEquals(slice(content, (long) i * REGION_SIZE, REGION_SIZE), buffer);
                fills.runAll();
            }
        }
        fills.runAll();
        assertEquals(
            "the failed chunk and every chunk after it",
            (long) size,
            (long) cache.counters().snapshot().get("tee_bytes_dropped_write_failed")
        );
        assertEquals(0L, cache.streamHeapInUse());

        int before = store.requests.size();
        try (InputStream in = object.newStream(0, size)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertEquals("the later stream requests the span from its start", new Request(0, size), store.requests.get(before));
    }

    /** A length past the end of the object is clamped to it rather than overflowing. */
    public void testStreamWithAHugeLengthIsClampedToTheObject() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        int size = REGION_SIZE + 100;
        byte[] content = store.put("s3://bucket/huge-length.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/huge-length.csv"));

        try (InputStream in = object.newStream(10, Long.MAX_VALUE - 5)) {
            assertArrayEquals(slice(content, 10, size - 10), in.readAllBytes());
        }
        assertEquals(List.of(new Request(0, size)), store.requests);
    }

    /**
     * A close from another thread that lands between the reader setting its request and checking for a close ends the request once:
     * the closing thread aborts it, and the reader, finding the close, does not abort it again.
     */
    public void testCloseRacingTheOpenAbortsTheRequestOnce() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.put("s3://bucket/race.csv", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/race.csv"));
        InputStream stream = object.newStream(0, REGION_SIZE);
        AtomicBoolean opened = new AtomicBoolean();
        store.onStreamOpened = () -> opened.set(true);
        AtomicBoolean fired = new AtomicBoolean();
        AtomicReference<Exception> closeFailure = new AtomicReference<>();
        cache.streamHandshakeHook(() -> {
            if (opened.get() && fired.compareAndSet(false, true)) {
                Thread closer = new Thread(() -> {
                    try {
                        stream.close();
                    } catch (Exception e) {
                        closeFailure.set(e);
                    }
                });
                closer.start();
                try {
                    closer.join(TimeUnit.SECONDS.toMillis(10));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        expectThrows(IOException.class, () -> stream.read(new byte[100]));
        assertTrue(fired.get());
        assertNull(closeFailure.get());
        assertEquals("the request is aborted once", 1, store.aborts.get());
        assertEquals(0, cache.streamChunksOut());
    }

    /** {@code read_bytes} counts the bytes a stream's reader took from the cache, not the chunk the stream read them into. */
    public void testReadBytesCountsWhatTheReaderTook() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/rb.csv", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/rb.csv"));
        try (InputStream in = object.newStream(0, REGION_SIZE)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        long before = cache.counters().readBytes.sum();

        try (InputStream in = object.newStream(0, REGION_SIZE)) {
            assertArrayEquals(slice(content, 0, 10), in.readNBytes(10));
        }
        assertEquals(before + 10, cache.counters().readBytes.sum());
    }

    /** A warm stream returns its chunk to the pool at the end of its span, before it is closed, as a cold one does. */
    public void testWarmStreamReturnsItsChunkAtTheEndOfItsSpan() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/end.csv", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/end.csv"));
        try (InputStream in = object.newStream(0, REGION_SIZE)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertEquals(0, cache.streamChunksOut());

        InputStream warm = object.newStream(0, REGION_SIZE);
        assertArrayEquals(content, warm.readAllBytes());
        assertEquals("the chunk is back at the end of the span", 0, cache.streamChunksOut());
        warm.close();
        assertEquals(1L, (long) cache.counters().snapshot().get("streams_without_request"));
        assertEquals(1, store.fetches.get());
    }

    /**
     * A warm stream takes no per-query permit: with the query's only permit taken it reads its whole span. A cold stream takes it at
     * its first read the cache cannot serve, not when it is opened, and releases it when it is closed.
     */
    public void testWarmStreamHoldsNoQueryPermit() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/qp.csv", REGION_SIZE, "v1");
        byte[] coldContent = store.put("s3://bucket/qp-cold.csv", REGION_SIZE, "v1");
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(1, 50L, null);
        StorageProvider provider = new QueryBudgetedStorageProvider(cache.wrap(store.provider()), budget);
        StorageObject object = provider.newObject(StoragePath.of("s3://bucket/qp.csv"));
        StorageObject cold = provider.newObject(StoragePath.of("s3://bucket/qp-cold.csv"));
        try (InputStream in = object.newStream(0, REGION_SIZE)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertEquals(0, budget.inFlight());
        int requests = store.fetches.get();

        InputStream coldStream = cold.newStream(0, REGION_SIZE);
        assertEquals("opening a stream takes no permit", 0, budget.inFlight());
        budget.acquire();
        try {
            try (InputStream in = object.newStream(0, REGION_SIZE)) {
                assertArrayEquals(content, in.readAllBytes());
            }
            expectThrows(EsRejectedExecutionException.class, coldStream::read);
            assertEquals(requests, store.fetches.get());
        } finally {
            budget.release();
        }
        try (coldStream) {
            assertArrayEquals(coldContent, coldStream.readAllBytes());
            assertEquals(requests + 1, store.fetches.get());
            assertEquals(1, budget.inFlight());
        }
        assertEquals(0, budget.inFlight());
    }

    /**
     * While the fill pool is writing the cache file, a stream whose first chunk is cached only in part, as a split's first pages are
     * once the probe that found its start has read them, does not read that part from the cache: a read of the cache file can queue
     * behind the write, and the stream needs its request for the rest anyway. It makes the one request an uncached stream makes, from
     * the page holding its first byte. With no write running, the cached part is served and reaches no store, even while another
     * stream's chunk waits in the fill pool's queue.
     */
    public void testPartlyCachedChunkIsNotReadWhileTheCacheIsWritten() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 4 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/split.csv", size, "v1");
        byte[] other = store.put("s3://bucket/other.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/split.csv"));
        long start = 1000;
        // The probe: it reads the first bytes of the split, and its pages, [0, 12288), are cached once the fill pool writes them.
        try (InputStream in = object.newStream(start, size - start)) {
            assertArrayEquals(slice(content, start, 8192), in.readNBytes(8192));
        }
        fills.runAll();
        assertFalse(cache.writesInFlight());

        // Another cold stream hands a chunk to the fill pool, which has not started writing it: nothing is being written.
        StorageObject writing = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/other.csv"));
        try (InputStream in = writing.newStream(0, REGION_SIZE)) {
            assertArrayEquals(slice(other, 0, REGION_SIZE), in.readAllBytes());
        }
        assertTrue(cache.streamHeapInUse() > 0);
        assertFalse(cache.writesInFlight());
        int requests = store.fetches.get();
        try (InputStream in = object.newStream(start, size - start)) {
            assertArrayEquals(slice(content, start, 8192), in.readNBytes(8192));
        }
        assertEquals("with no write running the cached part reaches no store", requests, store.fetches.get());
        assertEquals(8192L, (long) cache.counters().snapshot().get("stream_bytes_from_cache"));
        assertEquals(0L, (long) cache.counters().snapshot().get("stream_partial_reads_skipped"));

        // The same read while the fill pool is writing the queued chunk.
        store.requests.clear();
        AtomicBoolean ran = new AtomicBoolean();
        cache.cacheWriteHook(() -> {
            if (ran.compareAndSet(false, true)) {
                assertTrue(cache.writesInFlight());
                try (InputStream in = object.newStream(start, size - start)) {
                    assertArrayEquals(slice(content, start, 8192), in.readNBytes(8192));
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            }
        });
        fills.runAll();
        cache.cacheWriteHook(null);
        assertTrue(ran.get());
        assertFalse(cache.writesInFlight());
        assertEquals(List.of(new Request(0, size)), store.requests);
        assertEquals(8192L, (long) cache.counters().snapshot().get("stream_bytes_from_cache"));
        assertEquals(1L, (long) cache.counters().snapshot().get("stream_partial_reads_skipped"));
    }

    /**
     * A chunk with nothing of it cached, read while a write of another object is in flight, is not counted as a partly cached chunk
     * the gate skipped: the stream makes its one request, as it would without the gate.
     */
    public void testColdChunkDuringAWriteIsNotCountedAsSkipped() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        int size = 4 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/cold.csv", size, "v1");
        byte[] other = store.put("s3://bucket/other.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/cold.csv"));
        StorageObject writing = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/other.csv"));
        try (InputStream in = writing.newStream(0, REGION_SIZE)) {
            assertArrayEquals(slice(other, 0, REGION_SIZE), in.readAllBytes());
        }

        store.requests.clear();
        AtomicBoolean ran = new AtomicBoolean();
        cache.cacheWriteHook(() -> {
            if (ran.compareAndSet(false, true)) {
                assertTrue(cache.writesInFlight());
                try (InputStream in = object.newStream(0, size)) {
                    assertArrayEquals(slice(content, 0, 8192), in.readNBytes(8192));
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            }
        });
        fills.runAll();
        cache.cacheWriteHook(null);
        assertTrue(ran.get());
        assertEquals(List.of(new Request(0, size)), store.requests);
        assertEquals(0L, (long) cache.counters().snapshot().get("stream_partial_reads_skipped"));
    }

    /** A chunk cached whole is read from the cache while a write is in flight: the gate holds back partial reads only. */
    public void testWholeChunkIsReadFromTheCacheDuringAWrite() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/whole.csv", REGION_SIZE, "v1");
        byte[] other = store.put("s3://bucket/other.csv", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/whole.csv"));
        StorageObject writing = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/other.csv"));
        try (InputStream in = object.newStream(0, REGION_SIZE)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        fills.runAll();
        try (InputStream in = writing.newStream(0, REGION_SIZE)) {
            assertArrayEquals(other, in.readAllBytes());
        }

        int requests = store.fetches.get();
        long fromCache = cache.counters().streamBytesFromCache.sum();
        AtomicBoolean ran = new AtomicBoolean();
        cache.cacheWriteHook(() -> {
            if (ran.compareAndSet(false, true)) {
                assertTrue(cache.writesInFlight());
                try (InputStream in = object.newStream(0, REGION_SIZE)) {
                    assertArrayEquals(content, in.readAllBytes());
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            }
        });
        fills.runAll();
        cache.cacheWriteHook(null);
        assertTrue(ran.get());
        assertEquals("the whole chunk reached no store", requests, store.fetches.get());
        assertEquals(fromCache + REGION_SIZE, cache.counters().streamBytesFromCache.sum());
    }

    /** A copy into the cache file that fails still ends its write, so the gate does not stay on. */
    public void testWriteGateClearsAfterAFailedWrite() throws Exception {
        ManualExecutor fills = new ManualExecutor();
        startCache(fills);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/gate.csv", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/gate.csv"));
        cache.cacheWriteHook(() -> { throw new UncheckedIOException(new IOException("disk failed")); });

        assertArrayEquals(slice(content, 100, 1000), readBlocking(object, 100, 1000));
        fills.runAll();
        assertFalse(cache.writesInFlight());
        assertEquals(0L, cache.fillHeapInUse());
    }

    private static byte[] readAsync(StorageObject object, long position, int length) {
        PlainActionFuture<DirectReadBuffer> future = new PlainActionFuture<>();
        object.startReadBytesAsync(position, length, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        return bytes(future.actionGet(10, TimeUnit.SECONDS));
    }

    private static byte[] bytes(DirectReadBuffer buffer) {
        try (buffer) {
            ByteBuffer b = buffer.buffer();
            byte[] out = new byte[b.remaining()];
            b.get(out);
            return out;
        }
    }

    private static byte[] readBlocking(StorageObject object, long position, int length) throws IOException {
        ByteBuffer target = ByteBuffer.allocate(length);
        while (target.hasRemaining()) {
            int n = object.readBytes(position + target.position(), target);
            assertTrue(n > 0);
        }
        return target.array();
    }

    private static byte[] slice(byte[] content, long position, int length) {
        return Arrays.copyOfRange(content, (int) position, (int) position + length);
    }

    /** A buffer factory that counts what it allocated and what is still open. */
    private static final class CountingFactory implements DirectBufferFactory {
        final AtomicInteger allocations = new AtomicInteger();
        final AtomicInteger open = new AtomicInteger();

        @Override
        public DirectReadBuffer allocate(int length) {
            allocations.incrementAndGet();
            open.incrementAndGet();
            AtomicBoolean closed = new AtomicBoolean();
            return new DirectReadBuffer(ByteBuffer.allocate(length), () -> {
                if (closed.compareAndSet(false, true)) {
                    open.decrementAndGet();
                }
            });
        }
    }

    /** An object of 3 GiB that records the async reads it is asked for and answers each with no bytes, so none are held in memory. */
    private static final class HugeObject implements StorageObject {
        final List<Request> requests = new CopyOnWriteArrayList<>();
        private final StorageIdentity identity = StorageIdentity.unique();

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            requests.add(new Request(position, length));
            listener.onResponse(new DirectReadBuffer(ByteBuffer.allocate(0), () -> {}));
        }

        @Override
        public InputStream newStream(long position, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long length() {
            return 3L << 30;
        }

        @Override
        public long knownLength() {
            return 3L << 30;
        }

        @Override
        public String version() {
            return "v1";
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
            return StoragePath.of("s3://bucket/huge.parquet");
        }

        @Override
        public StorageIdentity storageIdentity() {
            return identity;
        }

        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}
    }

    /**
     * A stream request the store served: where it started, how many bytes it asked for, and whether it was the whole-object request
     * {@link StorageObject#newStream()} makes.
     */
    private record Request(long position, long length, boolean wholeObject) {
        Request(long position, long length) {
            this(position, length, false);
        }
    }

    /** One store: its objects by path, the version each reports, and a count of the requests it served. */
    private static final class FakeStore {
        final StorageIdentity identity = StorageIdentity.unique();
        final Map<String, byte[]> contents = new ConcurrentHashMap<>();
        final Map<String, String> versions = new ConcurrentHashMap<>();
        final AtomicInteger fetches = new AtomicInteger();
        /** The bytes readers took from the store's streams. */
        final AtomicLong bytesRead = new AtomicLong();
        /** Every stream request the store served, in order, as the range it was asked for. */
        final List<Request> requests = new CopyOnWriteArrayList<>();
        final List<Consumer<Exception>> parked = new CopyOnWriteArrayList<>();
        final CountDownLatch streamParked = new CountDownLatch(1);
        volatile boolean parkAsync;
        volatile boolean blockStreams;
        /** Thrown by every request while set, as the storage layer throws its typed failures: unchecked. */
        volatile RuntimeException failRequests;
        /** Thrown by an async read as it starts, instead of failing its listener. */
        volatile RuntimeException throwOnAsyncStart;
        volatile Runnable onStreamOpened = () -> {};
        volatile Runnable onStreamClosed = () -> {};
        /** Streams an object was asked to abort. */
        final AtomicInteger aborts = new AtomicInteger();
        /** Attempts of async reads to fail as a retried read's earlier attempts do: each allocates and releases a buffer first. */
        final AtomicInteger failedAsyncAttempts = new AtomicInteger();
        /**
         * While non-negative, a stream fails with a {@link SocketException} once it has returned this many bytes, as a dropped
         * connection does, for as long as {@link #faultsLeft} is positive; each such failure uses one up.
         */
        volatile long failAfterBytes = -1;
        final AtomicInteger faultsLeft = new AtomicInteger(Integer.MAX_VALUE);
        /** Reads made on a stream after it failed. */
        final AtomicInteger readsAfterFailure = new AtomicInteger();
        /**
         * While non-negative, a stream parks once it has returned this many bytes, until it or its object is closed, and then fails, as
         * a provider stream stuck on the network does when it is aborted.
         */
        volatile long parkAfterBytes = -1;
        /** Run when a stream has returned its last byte, before the reader goes on. */
        volatile Runnable onStreamDrained = () -> {};
        /** Yields the reading thread on each read of a stream, so a close from another thread can land inside the read. */
        volatile boolean yieldInReads;
        /** Bytes each object reports beyond its content, as an object that is shorter than its listing said does. */
        volatile long extraKnownLength;
        /** Calls of an object's own async read into a {@link ByteBuffer}. */
        final AtomicInteger byteBufferAsyncReads = new AtomicInteger();

        byte[] put(String path, int size, String version) {
            byte[] bytes = randomByteArrayOfLength(size);
            contents.put(path, bytes);
            if (version == null) {
                versions.remove(path);
            } else {
                versions.put(path, version);
            }
            return bytes;
        }

        void putBytes(String path, byte[] bytes, String version) {
            contents.put(path, bytes);
            versions.put(path, version);
        }

        StorageProvider provider() {
            return new FakeProvider(this, UnaryOperator.identity());
        }

        /** A provider whose objects have the retry layer over them, as the cache wraps them in production. */
        StorageProvider retryingProvider() {
            return new FakeProvider(this, object -> new RetryableStorageObject(object, new RetryPolicy(3, 1, 10)));
        }
    }

    private static final class FakeProvider implements StorageProvider {
        private final FakeStore store;
        private final UnaryOperator<StorageObject> wrap;

        FakeProvider(FakeStore store, UnaryOperator<StorageObject> wrap) {
            this.store = store;
            this.wrap = wrap;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            String p = path.toString();
            return wrap.apply(new FakeObject(store, path, store.contents.get(p), store.versions.get(p)));
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return newObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return newObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
            // The object pins the version it was asked for, as the real providers' seeded objects do.
            String p = path.toString();
            return wrap.apply(new FakeObject(store, path, store.contents.get(p), version));
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean exists(StoragePath path) {
            return store.contents.containsKey(path.toString());
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }

    private static final class FakeObject implements StorageObject {
        private final FakeStore store;
        private final StoragePath path;
        private final byte[] content;
        private final String version;
        private final CountDownLatch closed = new CountDownLatch(1);
        /** The requests made through this object, as a metered provider object counts them. */
        private final AtomicInteger requests = new AtomicInteger();

        FakeObject(FakeStore store, StoragePath path, byte[] content, String version) {
            this.store = store;
            this.path = path;
            this.content = content;
            this.version = version;
        }

        @Override
        public InputStream newStream() throws IOException {
            return open(0, READ_TO_END, true);
        }

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            return open(position, length, false);
        }

        @Override
        public void abortStream(InputStream stream) throws IOException {
            store.aborts.incrementAndGet();
            stream.close();
        }

        private InputStream open(long position, long length, boolean wholeObject) throws IOException {
            store.fetches.incrementAndGet();
            requests.incrementAndGet();
            store.requests.add(new Request(position, length == READ_TO_END ? content.length - position : length, wholeObject));
            if (store.failRequests != null) {
                throw store.failRequests;
            }
            store.onStreamOpened.run();
            int end = length == READ_TO_END ? content.length : (int) Math.min(content.length, position + length);
            if (store.blockStreams) {
                // Parks until the stream itself or its object is closed, as a provider stream stuck on the network does.
                CountDownLatch streamClosed = new CountDownLatch(1);
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        store.streamParked.countDown();
                        try {
                            while (streamClosed.getCount() > 0 && closed.getCount() > 0) {
                                streamClosed.await(10, TimeUnit.MILLISECONDS);
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        throw new IOException("read aborted");
                    }

                    @Override
                    public void close() {
                        streamClosed.countDown();
                    }
                };
            }
            InputStream bytes = new ByteArrayInputStream(content, (int) position, end - (int) position) {
                @Override
                public synchronized int read(byte[] b, int off, int len) {
                    int n = super.read(b, off, len);
                    if (n > 0) {
                        store.bytesRead.addAndGet(n);
                    }
                    if (n > 0 && available() == 0) {
                        store.onStreamDrained.run();
                    }
                    return n;
                }

                @Override
                public void close() throws IOException {
                    super.close();
                    store.onStreamClosed.run();
                }
            };
            // A dropped or stuck connection, when the test asks for one.
            CountDownLatch streamClosed = new CountDownLatch(1);
            return new FilterInputStream(bytes) {
                private long returned;
                private boolean failed;

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    if (failed) {
                        store.readsAfterFailure.incrementAndGet();
                    }
                    if (store.yieldInReads) {
                        Thread.yield();
                    }
                    long parkAfter = store.parkAfterBytes;
                    if (parkAfter >= 0) {
                        if (returned >= parkAfter) {
                            store.streamParked.countDown();
                            try {
                                while (streamClosed.getCount() > 0 && closed.getCount() > 0) {
                                    streamClosed.await(10, TimeUnit.MILLISECONDS);
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                            failed = true;
                            throw new IOException("read aborted");
                        }
                        len = (int) Math.min(len, parkAfter - returned);
                    }
                    long failAfter = store.failAfterBytes;
                    if (failAfter >= 0 && store.faultsLeft.get() > 0) {
                        if (returned >= failAfter) {
                            store.faultsLeft.decrementAndGet();
                            failed = true;
                            throw new SocketException("connection reset");
                        }
                        len = (int) Math.min(len, failAfter - returned);
                    }
                    int n = super.read(b, off, len);
                    if (n > 0) {
                        returned += n;
                    }
                    return n;
                }

                @Override
                public void close() throws IOException {
                    streamClosed.countDown();
                    super.close();
                }
            };
        }

        @Override
        public void readBytesAsync(long position, ByteBuffer target, Executor executor, ActionListener<Integer> listener) {
            store.byteBufferAsyncReads.incrementAndGet();
            StorageObject.super.readBytesAsync(position, target, executor, listener);
        }

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            if (store.throwOnAsyncStart != null) {
                throw store.throwOnAsyncStart;
            }
            while (store.failedAsyncAttempts.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                // A failed attempt the retry layer would make before this one: it allocates its buffer and releases it.
                try {
                    factory.allocate((int) length).close();
                } catch (Exception e) {
                    listener.onFailure(e);
                    return;
                }
            }
            if (store.parkAsync) {
                store.parked.add(failure -> {
                    if (failure == null) {
                        StorageObject.super.readBytesAsync(position, length, factory, executor, listener);
                    } else {
                        listener.onFailure(failure);
                    }
                });
            } else {
                StorageObject.super.readBytesAsync(position, length, factory, executor, listener);
            }
        }

        @Override
        public long length() {
            return content.length + store.extraKnownLength;
        }

        @Override
        public long knownLength() {
            return content.length + store.extraKnownLength;
        }

        @Override
        public String version() {
            return version;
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
            return path;
        }

        @Override
        public StorageIdentity storageIdentity() {
            return store.identity;
        }

        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

        @Override
        public StorageObjectMetrics metrics() {
            return new StorageObjectMetrics(requests.get(), 0, 0, 0);
        }

        @Override
        public void close() {
            closed.countDown();
        }
    }
}
