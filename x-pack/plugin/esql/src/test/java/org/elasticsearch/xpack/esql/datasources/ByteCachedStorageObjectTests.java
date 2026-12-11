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
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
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
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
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
        cache = new DatasetByteCache(service, fillExecutor, EsqlPlugin.EXTERNAL_CACHE_FILL_THREAD_POOL_NAME, maxFillHeap);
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
        assertEquals(0, cache.counters().fallbacks.sum());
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

    /** A stream request the store served: where it started and how many bytes it asked for. */
    private record Request(long position, long length) {}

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
