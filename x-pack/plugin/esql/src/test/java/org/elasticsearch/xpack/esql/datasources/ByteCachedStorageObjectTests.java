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
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.TestEnvironment;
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
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.junit.After;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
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
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.lessThanOrEqualTo;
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
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(CACHE_SIZE).getStringRep())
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
        cache = new DatasetByteCache(service, fillExecutor, EsqlPlugin.EXTERNAL_CACHE_FILL_THREAD_POOL_NAME, null, maxFillHeap);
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
        assertArrayEquals(slice(content, position, length), readAsync(object, position, length));
        assertEquals("the second read must not reach the store", 1, store.fetches.get());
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
        assertArrayEquals(slice(content, position, length), readBlocking(object, position, length));
        assertEquals("the second read must not reach the store", afterFirst, store.fetches.get());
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

    /** A stream that starts inside a region, as a split of a text file does, still makes one request across the regions it spans. */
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

    /** A fill the retry layer retries allocates a buffer per attempt against one heap reservation, and succeeds. */
    public void testRetriedAsyncFillAllocatesPerAttempt() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE, 1024 * 1024);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/r.parquet", 2 * REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/r.parquet"));
        store.failedAsyncAttempts.set(2);

        assertArrayEquals(slice(content, 1000, 9000), readAsync(object, 1000, 9000));
        assertEquals(0L, (long) cache.counters().snapshot().get("fallbacks"));
        assertEquals("the fill's heap reservation is released once, after its last buffer", 0L, cache.fillHeapInUse());
        assertArrayEquals(slice(content, 1000, 9000), readAsync(object, 1000, 9000));
        assertEquals("the second read is a hit", 1, store.fetches.get());
    }

    /**
     * A reader that stops after a few kilobytes of a long cold stream, as a record-boundary probe does, fetches a few kilobytes, not the
     * rest of the region.
     */
    public void testColdStreamReadBrieflyFetchesWhatItReads() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        int size = 4 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/probe.csv", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/probe.csv"));

        long start = 1000;
        try (InputStream in = object.newStream(start, size - start)) {
            assertArrayEquals(slice(content, start, 8192), in.readNBytes(8192));
        }
        assertEquals(1, store.fetches.get());
        assertThat(
            "a probe-sized read fetches its first chunk, widened to whole pages",
            store.bytesRead.get(),
            lessThanOrEqualTo((long) ByteCachedStorageObject.FIRST_STREAM_CHUNK + 2 * SharedBytes.PAGE_SIZE)
        );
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
     * and running the fill task completes the read; a hit completes before the call returns.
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
        assertFalse("the bytes are copied to the cache on the fill pool", miss.isDone());
        fills.runAllRunnableTasks();
        assertTrue(miss.isDone());
        assertArrayEquals(slice(content, 300, 2000), bytes(miss.actionGet()));

        PlainActionFuture<DirectReadBuffer> hit = new PlainActionFuture<>();
        object.startReadBytesAsync(300, 2000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, hit);
        assertTrue("a hit completes on the calling thread", hit.isDone());
        assertFalse(fills.hasRunnableTasks());
        assertArrayEquals(slice(content, 300, 2000), bytes(hit.actionGet()));
        assertEquals(1, store.fetches.get());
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

    /** Closing a stream aborts the fill it is running on its own thread, as closing an uncached stream aborts its request. */
    public void testClosingAStreamAbortsItsOwnFill() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.blockStreams = true;
        store.put("s3://bucket/h.csv", REGION_SIZE, "v1");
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
    }

    /**
     * A reader waiting on a gap another reader is filling is not failed by that reader's fetch failure (a cancelled query's, say):
     * the reader that started the fetch gets the failure, the waiter reads around the cache.
     */
    public void testReaderWaitingOnAnotherReadersFailedFillReadsAroundIt() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.parkAsync = true;
        byte[] content = store.put("s3://bucket/i.parquet", REGION_SIZE, "v1");
        StorageProvider provider = cache.wrap(store.provider());
        StorageObject first = provider.newObject(StoragePath.of("s3://bucket/i.parquet"));
        StorageObject second = provider.newObject(StoragePath.of("s3://bucket/i.parquet"));

        PlainActionFuture<DirectReadBuffer> claimed = new PlainActionFuture<>();
        first.startReadBytesAsync(300, 2000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, claimed);
        PlainActionFuture<DirectReadBuffer> waiting = new PlainActionFuture<>();
        second.startReadBytesAsync(400, 1000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, waiting);
        assertEquals("the second read waits on the first one's fill", 1, store.parked.size());

        store.parkAsync = false;
        store.parked.remove(0).accept(new IOException("boom"));
        Exception own = expectThrows(Exception.class, () -> claimed.actionGet(10, TimeUnit.SECONDS));
        Throwable cause = ExceptionsHelper.unwrap(own, IOException.class);
        assertNotNull(own.toString(), cause);
        assertEquals("the reader that started the fetch gets its failure", "boom", cause.getMessage());
        assertArrayEquals(slice(content, 400, 1000), bytes(waiting.actionGet(10, TimeUnit.SECONDS)));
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
        assertEquals(0, cache.counters().fallbacks.sum());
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

    /** A listener that throws on its response is completed once, and the result is not released under it. */
    public void testListenerThatThrowsIsCompletedOnce() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        store.put("s3://bucket/j.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/j.parquet"));
        readAsync(object, 0, 1000);
        int fetches = store.fetches.get();

        AtomicInteger responses = new AtomicInteger();
        AtomicInteger failures = new AtomicInteger();
        object.startReadBytesAsync(0, 1000, HEAP, EsExecutors.DIRECT_EXECUTOR_SERVICE, new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer buffer) {
                responses.incrementAndGet();
                throw new IllegalStateException("listener failed");
            }

            @Override
            public void onFailure(Exception e) {
                failures.incrementAndGet();
            }
        });
        assertEquals(1, responses.get());
        assertEquals(0, failures.get());
        assertEquals("no second read on the delegate", fetches, store.fetches.get());
    }

    /** An async fill that would pass the heap share of the fills in flight is refused, and the read goes around the cache. */
    public void testFillRefusedForHeapReadsAroundTheCache() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE, 100);
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/k.parquet", REGION_SIZE, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/k.parquet"));
        assertArrayEquals(slice(content, 0, 5000), readAsync(object, 0, 5000));
        assertEquals(1L, (long) cache.counters().snapshot().get("fills_refused_for_heap"));
        assertEquals(1L, (long) cache.counters().snapshot().get("fallbacks"));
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
     * A blocking read whose region is evicted between its fill and its read reads around the cache on its own thread: the bytes are
     * not fetched a second time on the fill pool through this reader's delegate.
     */
    public void testReadWhoseRegionIsEvictedAfterItsFillGoesAroundTheCache() throws Exception {
        ThreadLocal<Boolean> onFillPool = ThreadLocal.withInitial(() -> false);
        startCache(command -> {
            onFillPool.set(true);
            try {
                command.run();
            } finally {
                onFillPool.set(false);
            }
        });
        FakeStore store = new FakeStore();
        byte[] content = store.put("s3://bucket/m.csv", REGION_SIZE, "v1");
        AtomicInteger streamsOnFillPool = new AtomicInteger();
        store.onStreamOpened = () -> {
            if (onFillPool.get()) {
                streamsOnFillPool.incrementAndGet();
            }
        };
        AtomicBoolean evictOnce = new AtomicBoolean(true);
        store.onStreamDrained = () -> {
            if (evictOnce.compareAndSet(true, false)) {
                assertTrue(service.forceEvict(key -> true) > 0);
            }
        };
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/m.csv"));

        assertArrayEquals(slice(content, 100, 3000), readBlocking(object, 100, 3000));
        assertFalse("the region was evicted", evictOnce.get());
        assertEquals("no fetch ran on the fill pool", 0, streamsOnFillPool.get());
        assertEquals(1L, (long) cache.counters().snapshot().get("fallbacks"));
    }

    /**
     * The bypass of a cached stream reads only the bytes the stream holds: it reaches no store, where reading on would fill the
     * stream's remaining regions through the retrying delegate.
     */
    public void testWithoutResumeOfACachedStreamReadsOnlyWhatItHolds() throws Exception {
        startCache(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        FakeStore store = new FakeStore();
        int size = 3 * REGION_SIZE;
        byte[] content = store.put("s3://bucket/n.ndjson", size, "v1");
        StorageObject object = cache.wrap(store.provider()).newObject(StoragePath.of("s3://bucket/n.ndjson"));
        try (InputStream in = object.newStream(0, size)) {
            assertArrayEquals(slice(content, 0, 100), in.readNBytes(100));
            assertEquals("the first refill fetched the first region", 1, store.fetches.get());
            InputStream bypass = ResumeBypassingStorageObject.withoutResume(object, in);
            assertArrayEquals(
                "the first refill holds its first chunk",
                slice(content, 100, ByteCachedStorageObject.FIRST_STREAM_CHUNK - 100),
                bypass.readAllBytes()
            );
            assertEquals("the bypass reached no store", 1, store.fetches.get());
        }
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

    /** One store: its objects by path, the version each reports, and a count of the requests it served. */
    private static final class FakeStore {
        final StorageIdentity identity = StorageIdentity.unique();
        final Map<String, byte[]> contents = new ConcurrentHashMap<>();
        final Map<String, String> versions = new ConcurrentHashMap<>();
        final AtomicInteger fetches = new AtomicInteger();
        /** The bytes readers took from the store's streams. */
        final AtomicLong bytesRead = new AtomicLong();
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
        /** Attempts of async reads to fail as a retried read's earlier attempts do: each allocates and releases a buffer first. */
        final AtomicInteger failedAsyncAttempts = new AtomicInteger();
        /** Run when a stream has returned its last byte, before the reader goes on. */
        volatile Runnable onStreamDrained = () -> {};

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

        StorageProvider provider() {
            return new FakeProvider(this);
        }
    }

    private static final class FakeProvider implements StorageProvider {
        private final FakeStore store;

        FakeProvider(FakeStore store) {
            this.store = store;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            String p = path.toString();
            return new FakeObject(store, path, store.contents.get(p), store.versions.get(p));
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
            // The fill object pins the version it was asked for, as the real providers' seeded objects do.
            String p = path.toString();
            return new FakeObject(store, path, store.contents.get(p), version);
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
            return new ByteArrayInputStream(content, (int) position, end - (int) position) {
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
            return content.length;
        }

        @Override
        public long knownLength() {
            return content.length;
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
