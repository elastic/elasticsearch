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
import org.elasticsearch.core.Releasable;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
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
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import static org.elasticsearch.node.Node.NODE_NAME_SETTING;

/**
 * Reads through a real {@link SharedBlobCacheService} on a temporary data path, over a fake store that counts the requests it serves.
 */
public class ByteCachedStorageObjectTests extends ESTestCase {

    private static final int REGION_SIZE = 64 * 1024;
    private static final int CACHE_SIZE = 16 * REGION_SIZE;
    private static final DirectBufferFactory HEAP = length -> new DirectReadBuffer(ByteBuffer.allocate(length), () -> {});

    private DeterministicTaskQueue taskQueue;
    private NodeEnvironment environment;
    private SharedBlobCacheService<ByteCacheKey> service;
    private DatasetByteCache cache;

    private void startCache(Executor fillExecutor) throws IOException {
        startCache(fillExecutor, Long.MAX_VALUE);
    }

    private void startCache(Executor fillExecutor, long maxFillHeap) throws IOException {
        Settings settings = Settings.builder()
            .put(NODE_NAME_SETTING.getKey(), "node")
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(16L * REGION_SIZE).getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(REGION_SIZE).getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(REGION_SIZE).getStringRep())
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
        cache = new DatasetByteCache(service, fillExecutor, maxFillHeap);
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

    /** A stream request the store served: where it started and how many bytes it asked for. */
    private record Request(long position, long length) {}

    /** One store: its objects by path, the version each reports, and a count of the requests it served. */
    private static final class FakeStore {
        final StorageIdentity identity = StorageIdentity.unique();
        final Map<String, byte[]> contents = new ConcurrentHashMap<>();
        final Map<String, String> versions = new ConcurrentHashMap<>();
        final AtomicInteger fetches = new AtomicInteger();
        /** Every stream request the store served, in order, as the range it was asked for. */
        final List<Request> requests = new CopyOnWriteArrayList<>();
        final List<Consumer<Exception>> parked = new CopyOnWriteArrayList<>();
        volatile boolean parkAsync;
        /** Thrown by every request while set, as the storage layer throws its typed failures: unchecked. */
        volatile RuntimeException failRequests;
        /** Thrown by an async read as it starts, instead of failing its listener. */
        volatile RuntimeException throwOnAsyncStart;
        /** Attempts of async reads to fail as a retried read's earlier attempts do: each allocates and releases a buffer first. */
        final AtomicInteger failedAsyncAttempts = new AtomicInteger();
        /**
         * While non-negative, a stream fails with a {@link SocketException} once it has returned this many bytes, as a dropped
         * connection does, for as long as {@link #faultsLeft} is positive; each such failure uses one up.
         */
        volatile long failAfterBytes = -1;
        final AtomicInteger faultsLeft = new AtomicInteger(Integer.MAX_VALUE);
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
        public InputStream newStream(long position, long length) throws IOException {
            store.fetches.incrementAndGet();
            requests.incrementAndGet();
            store.requests.add(new Request(position, length == READ_TO_END ? content.length - position : length));
            if (store.failRequests != null) {
                throw store.failRequests;
            }
            int end = length == READ_TO_END ? content.length : (int) Math.min(content.length, position + length);
            InputStream bytes = new ByteArrayInputStream(content, (int) position, end - (int) position);
            // A dropped connection, when the test asks for one.
            return new FilterInputStream(bytes) {
                private long returned;

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    long failAfter = store.failAfterBytes;
                    if (failAfter >= 0 && store.faultsLeft.get() > 0) {
                        if (returned >= failAfter) {
                            store.faultsLeft.decrementAndGet();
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
