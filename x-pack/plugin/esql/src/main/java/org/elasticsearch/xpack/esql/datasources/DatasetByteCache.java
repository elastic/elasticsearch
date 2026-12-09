/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.blobcache.BlobCacheMetrics;
import org.elasticsearch.blobcache.shared.DefaultEvictionPolicy;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.threadpool.ScalingExecutorBuilder;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * A node-local disk cache for the bytes ES|QL reads from object storage, for every read that goes through a
 * {@link org.elasticsearch.xpack.esql.datasources.spi.StorageObject}, whatever the file type. It is a second instance of the blob
 * cache that searchable snapshots and stateless use, with a file of its own, so it can run on the same node as theirs. The cache does
 * not know what it holds: a node that restarts fills it anew.
 *
 * <p>Off unless {@link #CACHE_SIZE} is set. A prototype: it records what it does in {@link #counters()} rather than in telemetry.
 */
public final class DatasetByteCache implements Releasable {

    private static final Logger logger = LogManager.getLogger(DatasetByteCache.class);

    /** The size of the cache file; zero, the default, means no cache. */
    public static final Setting<ByteSizeValue> CACHE_SIZE = Setting.byteSizeSetting(
        "esql.external.cache.bytes.size",
        ByteSizeValue.ZERO,
        Setting.Property.NodeScope
    );

    /**
     * The size of one region. A cold sequential read issues one request per region it touches, and the reader that fills a region gets
     * its first bytes when the region's request has finished, so this trades request count against first-byte latency.
     */
    public static final Setting<ByteSizeValue> REGION_SIZE = Setting.byteSizeSetting(
        "esql.external.cache.bytes.region_size",
        ByteSizeValue.ofMb(16),
        Setting.Property.NodeScope
    );

    /** The pool that fills the gaps async reads claim; blocking reads fill on their own thread. */
    public static final String FILL_THREAD_POOL = "esql_external_cache_fill";

    /** Name of the cache file in the data path; distinct from the file of searchable snapshots and stateless. */
    static final String CACHE_FILE_NAME = "esql_external_cache";

    /** Size of the buffers that copy fetched bytes into the cache file, a multiple of {@link SharedBytes#PAGE_SIZE}. */
    static final int COPY_BUFFER_SIZE = 1 << 20;

    private static final int MAX_POOLED_COPY_BUFFERS = 64;

    public static List<Setting<?>> settings() {
        return List.of(CACHE_SIZE, REGION_SIZE);
    }

    public static ScalingExecutorBuilder fillExecutorBuilder(Settings settings) {
        return new ScalingExecutorBuilder(
            FILL_THREAD_POOL,
            0,
            ExternalSourceSettings.externalIoThreads(settings),
            TimeValue.timeValueSeconds(30),
            true
        );
    }

    /**
     * Builds the cache from node settings, or returns {@code null} when it is off or cannot run on this node. The cache is an
     * optimisation, so a node that cannot have one starts without it.
     */
    @Nullable
    public static DatasetByteCache create(Settings settings, NodeEnvironment environment, ThreadPool threadPool) {
        ByteSizeValue size = CACHE_SIZE.get(settings);
        if (size.getBytes() <= 0) {
            return null;
        }
        // The blob cache checks for one data path only with an assertion, and with assertions off would use the first.
        if (environment.nodeDataPaths().length != 1) {
            logger.warn(
                "ES|QL external byte cache is disabled: it needs exactly one data path, the node has [{}]",
                environment.nodeDataPaths().length
            );
            return null;
        }
        ByteSizeValue regionSize = REGION_SIZE.get(settings);
        if (size.getBytes() < regionSize.getBytes()) {
            logger.warn("ES|QL external byte cache is disabled: its size [{}] is below one region [{}]", size, regionSize);
            return null;
        }
        Settings shared = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), size.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), regionSize.getStringRep())
            .build();
        try {
            Executor fillExecutor = threadPool.executor(FILL_THREAD_POOL);
            SharedBlobCacheService<ByteCacheKey> service = new SharedBlobCacheService<>(
                environment,
                shared,
                threadPool,
                fillExecutor,
                BlobCacheMetrics.NOOP,
                System::nanoTime,
                new DefaultEvictionPolicy<>(),
                CACHE_FILE_NAME
            );
            logger.info("ES|QL external byte cache enabled: size [{}], region size [{}]", size, regionSize);
            long fillHeap = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes() / 32;
            DatasetByteCache cache = new DatasetByteCache(
                service,
                fillExecutor,
                FILL_THREAD_POOL,
                threadPool.getThreadContext(),
                fillHeap,
                COPY_BUFFER_SIZE
            );
            cache.countersLog = threadPool.scheduleWithFixedDelay(
                cache::logCountersIfChanged,
                TimeValue.timeValueMinutes(1),
                threadPool.generic()
            );
            return cache;
        } catch (RuntimeException e) {
            logger.warn("ES|QL external byte cache is disabled: it could not be created", e);
            return null;
        }
    }

    private final SharedBlobCacheService<ByteCacheKey> service;
    private final Executor fillExecutor;
    private final String fillPoolName;
    private final long usableCapacity;
    private final ArrayBlockingQueue<ByteBuffer> copyBuffers = new ArrayBlockingQueue<>(MAX_POOLED_COPY_BUFFERS);
    private final Counters counters = new Counters();
    @Nullable
    private final ThreadContext threadContext;
    private final long maxFillHeap;
    /** A fill reports progress to waiting readers once per copy buffer, so this is also how much a stream waits for before its first byte. */
    private final int copyBufferSize;
    private final AtomicLong fillHeap = new AtomicLong();
    @Nullable
    private volatile Scheduler.Cancellable countersLog;
    private Map<String, Long> lastLoggedCounters = Map.of();

    /**
     * @param threadContext restores the reader's context on completions that run on another reader's fill; {@code null} in tests
     * @param maxFillHeap   the heap the async fills in flight may hold for their fetched bytes
     * @param copyBufferSize the size of the buffers fills copy through; a multiple of the page size
     */
    DatasetByteCache(
        SharedBlobCacheService<ByteCacheKey> service,
        Executor fillExecutor,
        String fillPoolName,
        @Nullable ThreadContext threadContext,
        long maxFillHeap,
        int copyBufferSize
    ) {
        this.copyBufferSize = copyBufferSize;
        this.service = service;
        this.fillExecutor = fillExecutor;
        this.fillPoolName = fillPoolName;
        this.threadContext = threadContext;
        this.maxFillHeap = maxFillHeap;
        // Regions are allocated whole: the service has cacheSize / regionSize of them, so the space it can use may be less than the size.
        this.usableCapacity = (service.getCacheSize() / service.getRegionSize()) * service.getRegionSize();
    }

    /** Wraps a provider so that the objects it opens read through this cache. */
    public StorageProvider wrap(StorageProvider provider) {
        return new ByteCachedStorageProvider(provider, this);
    }

    SharedBlobCacheService<ByteCacheKey> service() {
        return service;
    }

    Executor fillExecutor() {
        return fillExecutor;
    }

    /** Whether the current thread is one of the fill pool's; a blocking read there is not served from the cache. */
    boolean onFillThread() {
        return fillPoolName.equals(EsExecutors.executorName(Thread.currentThread()));
    }

    @Nullable
    ThreadContext threadContext() {
        return threadContext;
    }

    boolean tryReserveFillHeap(long bytes) {
        long now = fillHeap.addAndGet(bytes);
        if (now > maxFillHeap) {
            fillHeap.addAndGet(-bytes);
            counters.fillsRefusedForHeap.increment();
            return false;
        }
        return true;
    }

    void releaseFillHeap(long bytes) {
        fillHeap.addAndGet(-bytes);
    }

    long usableCapacity() {
        return usableCapacity;
    }

    ByteBuffer acquireCopyBuffer() {
        ByteBuffer buffer = copyBuffers.poll();
        return buffer != null ? buffer : ByteBuffer.allocateDirect(copyBufferSize);
    }

    void releaseCopyBuffer(ByteBuffer buffer) {
        buffer.clear();
        copyBuffers.offer(buffer);
    }

    public Counters counters() {
        return counters;
    }

    public SharedBlobCacheService.Stats stats() {
        return service.getStats();
    }

    @Override
    public void close() {
        Scheduler.Cancellable log = countersLog;
        if (log != null) {
            log.cancel();
        }
        service.close();
    }

    /** The prototype has no stats API, so what the cache did is logged when it changes; the measurements read it from the log. */
    private void logCountersIfChanged() {
        Map<String, Long> now = counters.snapshot();
        if (now.equals(lastLoggedCounters) == false) {
            lastLoggedCounters = now;
            logger.info("ES|QL external byte cache counters {}", new TreeMap<>(now));
        }
    }

    /** What the cache did, for the prototype's measurements. */
    public static final class Counters {
        final LongAdder asyncHits = new LongAdder();
        final LongAdder asyncMisses = new LongAdder();
        final LongAdder blockingHits = new LongAdder();
        final LongAdder blockingMisses = new LongAdder();
        final LongAdder streamsOpened = new LongAdder();
        final LongAdder notCacheable = new LongAdder();
        final LongAdder streamsTooLarge = new LongAdder();
        final LongAdder passedThroughOnFillThread = new LongAdder();
        final LongAdder fallbacks = new LongAdder();
        final LongAdder fillRequests = new LongAdder();
        final LongAdder fillBytes = new LongAdder();
        final LongAdder streamHits = new LongAdder();
        final LongAdder streamMisses = new LongAdder();
        final LongAdder fillsRefusedForHeap = new LongAdder();

        public Map<String, Long> snapshot() {
            return Map.ofEntries(
                Map.entry("async_hits", asyncHits.sum()),
                Map.entry("async_misses", asyncMisses.sum()),
                Map.entry("blocking_hits", blockingHits.sum()),
                Map.entry("blocking_misses", blockingMisses.sum()),
                Map.entry("streams_opened", streamsOpened.sum()),
                Map.entry("not_cacheable", notCacheable.sum()),
                Map.entry("streams_too_large", streamsTooLarge.sum()),
                Map.entry("passed_through_on_fill_thread", passedThroughOnFillThread.sum()),
                Map.entry("fallbacks", fallbacks.sum()),
                Map.entry("fill_requests", fillRequests.sum()),
                Map.entry("fill_bytes", fillBytes.sum()),
                Map.entry("stream_hits", streamHits.sum()),
                Map.entry("stream_misses", streamMisses.sum()),
                Map.entry("fills_refused_for_heap", fillsRefusedForHeap.sum())
            );
        }
    }
}
