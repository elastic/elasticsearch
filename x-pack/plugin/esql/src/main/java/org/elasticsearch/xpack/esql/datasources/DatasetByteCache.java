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
import org.elasticsearch.common.settings.SettingsException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

/**
 * A node-local disk cache for the bytes ES|QL reads from object storage, for every read that goes through a
 * {@link org.elasticsearch.xpack.esql.datasources.spi.StorageObject}, whatever the file type. It is a second instance of the blob
 * cache that searchable snapshots and stateless use, with a file of its own, so it can run on the same node as theirs. The cache does
 * not know what it holds: a node that restarts fills it anew.
 *
 * <p>Behind {@link #FEATURE_FLAG}, and off unless {@link #MAX_SIZE} or {@link #MAX_SIZE_RATIO_TO_TOTAL_SPACE} is set as well. What it
 * did is in {@link #counters()}, which it reports to the node's meter registry and logs at {@code DEBUG} when they change.
 */
public final class DatasetByteCache implements Releasable {

    private static final Logger logger = LogManager.getLogger(DatasetByteCache.class);

    /**
     * Gates the cache: with the flag off its settings and fill pool are not registered and no cache is built. Snapshot-on,
     * release-off; override in release with {@code -Des.esql_external_byte_cache_feature_flag_enabled=true}.
     */
    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("esql_external_byte_cache");

    /** The largest the cache file may be; zero, the default, sets no size. */
    public static final Setting<ByteSizeValue> MAX_SIZE = new Setting<>(
        "esql.external.cache.max_size",
        ByteSizeValue.ZERO.getStringRep(),
        s -> ByteSizeValue.parseBytesSizeValue(s, "esql.external.cache.max_size"),
        new Setting.Validator<>() {
            @Override
            public void validate(ByteSizeValue value) {
                if (value.getBytes() < 0) {
                    throw new SettingsException("setting [esql.external.cache.max_size] must be non-negative");
                }
            }

            @Override
            public void validate(ByteSizeValue value, Map<Setting<?>, Object> settings, boolean isPresent) {
                if (value.getBytes() > 0) {
                    rejectMultipleDataPaths("esql.external.cache.max_size", value.getStringRep(), settings);
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                return List.<Setting<?>>of(Environment.PATH_DATA_SETTING).iterator();
            }
        },
        Setting.Property.NodeScope
    );

    /**
     * The largest the cache file may be as a share of the total size of the data path's filesystem, in {@code (0, 1]}; the default,
     * {@code -1}, sets no share. With {@link #MAX_SIZE} also set, the smaller of the two is the size.
     */
    public static final Setting<Double> MAX_SIZE_RATIO_TO_TOTAL_SPACE = new Setting<>(
        "esql.external.cache.max_size_ratio_to_total_space",
        "-1",
        s -> Setting.parseDouble(s, -1, Double.MAX_VALUE, "esql.external.cache.max_size_ratio_to_total_space", false),
        new Setting.Validator<>() {
            @Override
            public void validate(Double value) {}

            @Override
            public void validate(Double value, Map<Setting<?>, Object> settings, boolean isPresent) {
                if (isPresent == false) {
                    return;
                }
                if (value <= 0 || value > 1) {
                    throw new IllegalArgumentException(
                        "setting [esql.external.cache.max_size_ratio_to_total_space] must be above 0 and at most 1, got [" + value + "]"
                    );
                }
                rejectMultipleDataPaths("esql.external.cache.max_size_ratio_to_total_space", value.toString(), settings);
            }

            @Override
            public Iterator<Setting<?>> settings() {
                return List.<Setting<?>>of(Environment.PATH_DATA_SETTING).iterator();
            }
        },
        Setting.Property.NodeScope
    );

    /**
     * The blob cache keeps its file in one data path, so, as for its own size setting, a size is refused on a node with several.
     */
    private static void rejectMultipleDataPaths(String key, String value, Map<Setting<?>, Object> settings) {
        @SuppressWarnings("unchecked")
        List<String> dataPaths = (List<String>) settings.get(Environment.PATH_DATA_SETTING);
        if (dataPaths.size() > 1) {
            throw new SettingsException(
                "setting [{}={}] is not permitted on nodes with multiple data paths [{}]",
                key,
                value,
                String.join(",", dataPaths)
            );
        }
    }

    /**
     * The size of one region, the unit the cache allocates and evicts. A miss fetches only the bytes it reads, but they hold a whole
     * region, so columnar reads that touch a little of many regions fill a cache of large regions long before its bytes are used. The
     * region size does not change how many requests a miss makes: a cached read that misses makes the request it would have made
     * without the cache.
     */
    public static final Setting<ByteSizeValue> REGION_SIZE = new Setting<>(
        "esql.external.cache.region_size",
        ByteSizeValue.ofMb(4).getStringRep(),
        s -> ByteSizeValue.parseBytesSizeValue(s, "esql.external.cache.region_size"),
        value -> {
            // The blob cache's own checks on its region size, which it reads as an int.
            if (value.getBytes() <= 0 || value.getBytes() > Integer.MAX_VALUE || value.getBytes() % SharedBytes.PAGE_SIZE != 0) {
                throw new SettingsException(
                    "setting [esql.external.cache.region_size] must be greater than zero, at most [{}] bytes and a multiple of [{}], "
                        + "got [{}]",
                    Integer.MAX_VALUE,
                    SharedBytes.PAGE_SIZE,
                    value.getStringRep()
                );
            }
        },
        Setting.Property.NodeScope
    );

    /** Name of the cache file in the data path; distinct from the file of searchable snapshots and stateless. */
    static final String CACHE_FILE_NAME = "esql_external_cache";

    /** Size of the buffers that copy fetched bytes into the cache file, a multiple of {@link SharedBytes#PAGE_SIZE}. */
    static final int COPY_BUFFER_SIZE = 1 << 20;

    private static final int MAX_POOLED_COPY_BUFFERS = 64;

    /**
     * Size of a stream's chunk: the heap buffer a warm stream reads the cache into, and the one a cold stream copies the bytes it
     * passes on into before they are written to the cache behind it. A multiple of {@link SharedBytes#PAGE_SIZE}.
     */
    static final int STREAM_CHUNK_SIZE = 256 * 1024;

    private static final int MAX_POOLED_STREAM_CHUNKS = 64;

    /** The cache's settings, or none with {@link #FEATURE_FLAG} off. */
    public static List<Setting<?>> settings() {
        return settings(FEATURE_FLAG.isEnabled());
    }

    static List<Setting<?>> settings(boolean featureFlag) {
        return featureFlag ? List.of(MAX_SIZE, MAX_SIZE_RATIO_TO_TOTAL_SPACE, REGION_SIZE) : List.of();
    }

    /**
     * The size of the cache file: {@link #MAX_SIZE}, the share {@link #MAX_SIZE_RATIO_TO_TOTAL_SPACE} gives of {@code totalSpace}, or
     * the smaller of the two when both are set; zero when neither is.
     */
    static long resolveSize(Settings settings, LongSupplier totalSpace) {
        long maxSize = MAX_SIZE.get(settings).getBytes();
        if (MAX_SIZE_RATIO_TO_TOTAL_SPACE.exists(settings) == false) {
            return maxSize;
        }
        long share = (long) (MAX_SIZE_RATIO_TO_TOTAL_SPACE.get(settings) * totalSpace.getAsLong());
        return maxSize > 0 ? Math.min(maxSize, share) : share;
    }

    /**
     * Builds the cache from node settings, as searchable snapshots and stateless build theirs: with a size of zero when neither size
     * setting is set, in which case the blob cache creates no file and deletes the one an earlier start left, and a failure to create
     * it, such as too little free space for the file, fails the node's start. Unlike searchable snapshots, which build theirs only on
     * nodes that can hold data, it is built on every node: a coordinating node reads datasets itself when it runs a scan locally.
     */
    public static DatasetByteCache create(
        Settings settings,
        NodeEnvironment environment,
        ThreadPool threadPool,
        String fillPoolName,
        MeterRegistry meterRegistry
    ) {
        ByteSizeValue size = ByteSizeValue.ofBytes(resolveSize(settings, () -> SharedBlobCacheService.totalFsSize(environment)));
        ByteSizeValue regionSize = REGION_SIZE.get(settings);
        // The blob cache reads its configuration from its own settings, which on this node belong to searchable snapshots and
        // stateless, so it gets settings of its own built from this cache's. This cache's settings check their values first, so the
        // blob cache's checks, which name its own settings, do not fail on them.
        Settings shared = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), size.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), regionSize.getStringRep())
            .build();
        Executor fillExecutor = threadPool.executor(fillPoolName);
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
        long fillHeap = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes() / 32;
        // A budget of its own for the chunks streams hand to the fill pool, so async fills cannot starve streams of it, nor streams
        // async fills.
        long streamHeap = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes() / 32;
        DatasetByteCache cache = new DatasetByteCache(
            service,
            fillExecutor,
            fillPoolName,
            threadPool.getThreadContext(),
            fillHeap,
            streamHeap
        );
        DatasetByteCacheMetrics.register(meterRegistry, cache);
        if (cache.enabled()) {
            logger.info("ES|QL external byte cache enabled: size [{}], region size [{}]", size, regionSize);
            cache.countersLog = threadPool.scheduleWithFixedDelay(
                cache::logCountersIfChanged,
                TimeValue.timeValueMinutes(1),
                threadPool.generic()
            );
        }
        return cache;
    }

    private final SharedBlobCacheService<ByteCacheKey> service;
    private final Executor fillExecutor;
    private final String fillPoolName;
    private final long usableCapacity;
    private final ArrayBlockingQueue<ByteBuffer> copyBuffers = new ArrayBlockingQueue<>(MAX_POOLED_COPY_BUFFERS);
    private final ArrayBlockingQueue<byte[]> streamChunks = new ArrayBlockingQueue<>(MAX_POOLED_STREAM_CHUNKS);
    /**
     * The stream chunks handed out and not yet returned, kept only when assertions are enabled: a chunk returned twice, or written
     * after it was returned, would hand one stream's bytes to another's write. An array's identity is its equality.
     */
    private final Set<byte[]> streamChunksOut = ConcurrentHashMap.newKeySet();
    private final Counters counters = new Counters();
    @Nullable
    private final ThreadContext threadContext;
    private final long maxFillHeap;
    private final AtomicLong fillHeap = new AtomicLong();
    private final long maxStreamHeap;
    private final AtomicLong streamHeap = new AtomicLong();
    private final AtomicInteger writes = new AtomicInteger();
    @Nullable
    private volatile Scheduler.Cancellable countersLog;
    private Map<String, Long> lastLoggedCounters = Map.of();

    /**
     * @param threadContext restores the reader's context on completions that run on another reader's fill; {@code null} in tests
     * @param maxFillHeap   the heap the async fills in flight may hold for their fetched bytes
     */
    DatasetByteCache(
        SharedBlobCacheService<ByteCacheKey> service,
        Executor fillExecutor,
        String fillPoolName,
        @Nullable ThreadContext threadContext,
        long maxFillHeap
    ) {
        this(service, fillExecutor, fillPoolName, threadContext, maxFillHeap, maxFillHeap);
    }

    /**
     * @param maxStreamHeap the heap the chunks streams have handed to the fill pool, and that wait there to be written, may hold
     */
    DatasetByteCache(
        SharedBlobCacheService<ByteCacheKey> service,
        Executor fillExecutor,
        String fillPoolName,
        @Nullable ThreadContext threadContext,
        long maxFillHeap,
        long maxStreamHeap
    ) {
        this.service = service;
        this.fillExecutor = fillExecutor;
        this.fillPoolName = fillPoolName;
        this.threadContext = threadContext;
        this.maxFillHeap = maxFillHeap;
        this.maxStreamHeap = maxStreamHeap;
        // Regions are allocated whole: the service has cacheSize / regionSize of them, so the space it can use may be less than the size.
        this.usableCapacity = (service.getCacheSize() / service.getRegionSize()) * service.getRegionSize();
    }

    /** Whether the cache has room for a region: one whose size is zero, or below one region, holds nothing and is not read through. */
    public boolean enabled() {
        return usableCapacity > 0;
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

    /** The heap the async fills in flight hold now. */
    long fillHeapInUse() {
        return fillHeap.get();
    }

    long usableCapacity() {
        return usableCapacity;
    }

    /**
     * Reserves heap for a stream chunk on its way to the cache file. A refusal is never a failure: the stream passes its bytes on and
     * does not cache that chunk, so the cache can only ever skip work, never hold a reader back.
     */
    boolean tryReserveStreamHeap(long bytes) {
        long now = streamHeap.addAndGet(bytes);
        if (now > maxStreamHeap) {
            streamHeap.addAndGet(-bytes);
            return false;
        }
        return true;
    }

    void releaseStreamHeap(long bytes) {
        streamHeap.addAndGet(-bytes);
    }

    /** The heap the stream chunks waiting to be written hold now. */
    long streamHeapInUse() {
        return streamHeap.get();
    }

    /**
     * Whether the fill pool is copying bytes it holds into the cache file now: a stream's chunk, or an async read's fetched bytes,
     * between {@link #startWrite} and {@link #endWrite}. A fetch still waiting on storage, a chunk queued for the pool, and a blocking
     * range read's fill, which writes on the reader's own thread as it reads from storage, are not counted.
     */
    boolean writesInFlight() {
        return writes.get() > 0;
    }

    void startWrite() {
        writes.incrementAndGet();
    }

    void endWrite() {
        writes.decrementAndGet();
    }

    /**
     * Run by the fill pool inside {@link #startWrite} / {@link #endWrite}, and only through an assertion, so a test can read the cache
     * while a write is in progress; null, and never called with assertions off, in production.
     */
    private volatile Runnable cacheWriteHook;

    void cacheWriteHook(Runnable hook) {
        this.cacheWriteHook = hook;
    }

    /** Runs the test hook, if any; returns true so that it can be called from an assertion. */
    boolean runCacheWriteHook() {
        Runnable hook = cacheWriteHook;
        if (hook != null) {
            hook.run();
        }
        return true;
    }

    /** A chunk of {@link #STREAM_CHUNK_SIZE} bytes, pooled: a cold stream hands one to the fill pool every chunk it reads. */
    byte[] acquireStreamChunk() {
        byte[] pooled = streamChunks.poll();
        byte[] chunk = pooled != null ? pooled : new byte[STREAM_CHUNK_SIZE];
        assert streamChunksOut.add(chunk) : "a stream chunk was handed out while in use";
        return chunk;
    }

    /** Returns a chunk to the pool; only its last owner may, since the pool hands it to the next stream as it is. */
    void releaseStreamChunk(byte[] chunk) {
        assert streamChunksOut.remove(chunk) : "a stream chunk was returned twice, or was never handed out";
        streamChunks.offer(chunk);
    }

    /** Whether {@code chunk} is out of the pool: an assertion that its holder still owns it before writing into it. */
    boolean streamChunkIsOut(byte[] chunk) {
        return streamChunksOut.contains(chunk);
    }

    /** The stream chunks handed out and not returned; only counted when assertions are enabled. */
    int streamChunksOut() {
        return streamChunksOut.size();
    }

    /**
     * Run by a stream between writing its side of the close/read handshake and reading the other's, and only through an assertion, so
     * a test can widen that gap; null, and never called with assertions off, in production.
     */
    private volatile Runnable streamHandshakeHook;

    void streamHandshakeHook(Runnable hook) {
        this.streamHandshakeHook = hook;
    }

    /** Runs the test hook, if any; returns true so that it can be called from an assertion. */
    boolean runStreamHandshakeHook() {
        Runnable hook = streamHandshakeHook;
        if (hook != null) {
            hook.run();
        }
        return true;
    }

    ByteBuffer acquireCopyBuffer() {
        ByteBuffer buffer = copyBuffers.poll();
        return buffer != null ? buffer : ByteBuffer.allocateDirect(COPY_BUFFER_SIZE);
    }

    void releaseCopyBuffer(ByteBuffer buffer) {
        buffer.clear();
        copyBuffers.offer(buffer);
    }

    Counters counters() {
        return counters;
    }

    @Override
    public void close() {
        Scheduler.Cancellable log = countersLog;
        if (log != null) {
            log.cancel();
        }
        service.close();
    }

    /** There is no stats API for the cache, so its counters reach an operator diagnosing it through this log line. */
    void logCountersIfChanged() {
        if (logger.isDebugEnabled() == false) {
            return;
        }
        Map<String, Long> now = counters.snapshot();
        if (now.equals(lastLoggedCounters) == false) {
            lastLoggedCounters = now;
            logger.debug("ES|QL external byte cache counters {}", new TreeMap<>(now));
        }
    }

    /** What the cache did since the node started: hits, misses, reads it passed through and why, and the bytes it fetched. */
    static final class Counters {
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
        final LongAdder readBytes = new LongAdder();
        final LongAdder fillsRefusedForHeap = new LongAdder();
        /**
         * Streams that opened their storage request, and streams that read from the cache and closed without opening one, so that
         * every byte they read was served by the cache. A stream that read nothing is in neither.
         */
        final LongAdder streamRequests = new LongAdder();
        final LongAdder streamsFullyCached = new LongAdder();
        /** Bytes streams handed their readers from the cache, and from their storage request. */
        final LongAdder streamBytesFromCache = new LongAdder();
        final LongAdder streamBytesFromStore = new LongAdder();
        /** Bytes streams read from storage only for the cache: the partial pages before and after their span. */
        final LongAdder streamPadBytes = new LongAdder();
        /** Streams that served a cached prefix of their span and then opened their request for the rest. */
        final LongAdder streamSwitchesToStore = new LongAdder();
        final LongAdder streamPartialReadsSkipped = new LongAdder();
        /** Bytes streams read from storage and did not cache, by why. */
        final LongAdder teeDroppedForHeap = new LongAdder();
        final LongAdder teeDroppedRejected = new LongAdder();
        final LongAdder teeDroppedWriteFailed = new LongAdder();
        final LongAdder teeDroppedPartialPage = new LongAdder();
        /** Bytes streams read from storage whose write found them cached already, or being filled by another reader. */
        final LongAdder teeBytesAlreadyCached = new LongAdder();

        Map<String, Long> snapshot() {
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
                Map.entry("read_bytes", readBytes.sum()),
                Map.entry("fills_refused_for_heap", fillsRefusedForHeap.sum()),
                Map.entry("stream_requests", streamRequests.sum()),
                Map.entry("streams_fully_cached", streamsFullyCached.sum()),
                Map.entry("stream_bytes_from_cache", streamBytesFromCache.sum()),
                Map.entry("stream_bytes_from_store", streamBytesFromStore.sum()),
                Map.entry("stream_pad_bytes", streamPadBytes.sum()),
                Map.entry("stream_switches_to_store", streamSwitchesToStore.sum()),
                Map.entry("stream_partial_reads_skipped", streamPartialReadsSkipped.sum()),
                Map.entry("tee_bytes_dropped_heap", teeDroppedForHeap.sum()),
                Map.entry("tee_bytes_dropped_rejected", teeDroppedRejected.sum()),
                Map.entry("tee_bytes_dropped_write_failed", teeDroppedWriteFailed.sum()),
                Map.entry("tee_bytes_dropped_partial_page", teeDroppedPartialPage.sum()),
                Map.entry("tee_bytes_already_cached", teeBytesAlreadyCached.sum())
            );
        }
    }
}
