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
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.ScalingExecutorBuilder;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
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
 * <p>Behind {@link #FEATURE_FLAG}, and off unless {@link #MAX_SIZE} or {@link #MAX_SIZE_RATIO_TO_TOTAL_SPACE} is set as well. What it
 * did is in {@link #counters()}, which it reports to the node's meter registry and logs at {@code DEBUG} when they change.
 */
public final class DatasetByteCache implements Releasable {

    private static final Logger logger = LogManager.getLogger(DatasetByteCache.class);

    /**
     * Gates the cache: with the flag off its settings are not registered and no node creates it. Snapshot-on, release-off; override in
     * release with {@code -Des.esql_external_byte_cache_feature_flag_enabled=true}.
     */
    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("esql_external_byte_cache");

    /** The largest the cache file may be; zero, the default, sets no size. */
    public static final Setting<ByteSizeValue> MAX_SIZE = Setting.byteSizeSetting(
        "esql.external.cache.max_size",
        ByteSizeValue.ZERO,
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
                if (isPresent && (value <= 0 || value > 1)) {
                    throw new IllegalArgumentException(
                        "setting [esql.external.cache.max_size_ratio_to_total_space] must be above 0 and at most 1, got [" + value + "]"
                    );
                }
            }
        },
        Setting.Property.NodeScope
    );

    /**
     * The size of one region, the unit the cache allocates and evicts. A miss fetches only the bytes it reads, but they hold a whole
     * region, so columnar reads that touch a little of many regions fill a cache of large regions long before its bytes are used. A
     * cold sequential read issues one request per region it touches, so smaller regions cost requests on text formats.
     */
    public static final Setting<ByteSizeValue> REGION_SIZE = Setting.byteSizeSetting(
        "esql.external.cache.region_size",
        ByteSizeValue.ofMb(4),
        Setting.Property.NodeScope
    );

    /** The pool that fills the gaps async reads claim; blocking reads fill on their own thread. Registered only when the cache is on. */
    public static final String FILL_THREAD_POOL = "esql_external_cache_fill";

    /** Name of the cache file in the data path; distinct from the file of searchable snapshots and stateless. */
    static final String CACHE_FILE_NAME = "esql_external_cache";

    /** Size of the buffers that copy fetched bytes into the cache file, a multiple of {@link SharedBytes#PAGE_SIZE}. */
    static final int COPY_BUFFER_SIZE = 1 << 20;

    private static final int MAX_POOLED_COPY_BUFFERS = 64;

    /** The cache's settings, or none with {@link #FEATURE_FLAG} off. */
    public static List<Setting<?>> settings() {
        return settings(FEATURE_FLAG.isEnabled());
    }

    static List<Setting<?>> settings(boolean featureFlag) {
        return featureFlag ? List.of(MAX_SIZE, MAX_SIZE_RATIO_TO_TOTAL_SPACE, REGION_SIZE) : List.of();
    }

    private static boolean configured(Settings settings, boolean featureFlag) {
        return featureFlag && (MAX_SIZE.get(settings).getBytes() > 0 || MAX_SIZE_RATIO_TO_TOTAL_SPACE.exists(settings));
    }

    /**
     * The size of the cache file: {@link #MAX_SIZE}, the share {@link #MAX_SIZE_RATIO_TO_TOTAL_SPACE} gives of {@code totalSpace}, or
     * the smaller of the two when both are set; zero when neither is.
     */
    static long resolveSize(Settings settings, long totalSpace) {
        long maxSize = MAX_SIZE.get(settings).getBytes();
        if (MAX_SIZE_RATIO_TO_TOTAL_SPACE.exists(settings) == false) {
            return maxSize;
        }
        long share = (long) (MAX_SIZE_RATIO_TO_TOTAL_SPACE.get(settings) * totalSpace);
        return maxSize > 0 ? Math.min(maxSize, share) : share;
    }

    /** The builder of the fill pool, or none when the cache is off: a node without the cache has no use for the pool. */
    public static List<ExecutorBuilder<?>> fillExecutorBuilders(Settings settings) {
        return fillExecutorBuilders(settings, FEATURE_FLAG.isEnabled());
    }

    static List<ExecutorBuilder<?>> fillExecutorBuilders(Settings settings, boolean featureFlag) {
        if (configured(settings, featureFlag) == false) {
            return List.of();
        }
        return List.of(
            new ScalingExecutorBuilder(
                FILL_THREAD_POOL,
                0,
                ExternalSourceSettings.externalIoThreads(settings),
                TimeValue.timeValueSeconds(30),
                true
            )
        );
    }

    /**
     * Builds the cache from node settings, or returns {@code null} when it is off or cannot run on this node. The cache is an
     * optimisation, so a node that cannot have one starts without it. A node without one deletes the cache file an earlier start
     * left, so turning the cache off gives its disk space back.
     */
    @Nullable
    public static DatasetByteCache create(
        Settings settings,
        NodeEnvironment environment,
        ThreadPool threadPool,
        MeterRegistry meterRegistry
    ) {
        return create(settings, environment, threadPool, meterRegistry, FEATURE_FLAG.isEnabled());
    }

    @Nullable
    static DatasetByteCache create(
        Settings settings,
        NodeEnvironment environment,
        ThreadPool threadPool,
        MeterRegistry meterRegistry,
        boolean featureFlag
    ) {
        if (configured(settings, featureFlag) == false) {
            deleteCacheFile(environment);
            return null;
        }
        // The blob cache checks for one data path only with an assertion, and with assertions off would use the first.
        if (environment.nodeDataPaths().length != 1) {
            logger.warn(
                "ES|QL external byte cache is disabled: it needs exactly one data path, the node has [{}]",
                environment.nodeDataPaths().length
            );
            deleteCacheFile(environment);
            return null;
        }
        final ByteSizeValue size;
        try {
            size = ByteSizeValue.ofBytes(resolveSize(settings, SharedBlobCacheService.totalFsSize(environment)));
        } catch (RuntimeException e) {
            logger.warn("ES|QL external byte cache is disabled: the size of the data path's filesystem could not be read", e);
            deleteCacheFile(environment);
            return null;
        }
        ByteSizeValue regionSize = REGION_SIZE.get(settings);
        if (size.getBytes() < regionSize.getBytes()) {
            logger.warn("ES|QL external byte cache is disabled: its size [{}] is below one region [{}]", size, regionSize);
            deleteCacheFile(environment);
            return null;
        }
        // The blob cache gets settings of its own, not this node's: its size validator admits a positive size only on nodes with the
        // frozen, search or indexing role, and this cache serves ES|QL on any node, so the validator must see the default roles.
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
            DatasetByteCache cache = new DatasetByteCache(service, fillExecutor, FILL_THREAD_POOL, threadPool.getThreadContext(), fillHeap);
            cache.countersLog = threadPool.scheduleWithFixedDelay(
                cache::logCountersIfChanged,
                TimeValue.timeValueMinutes(1),
                threadPool.generic()
            );
            DatasetByteCacheMetrics.register(meterRegistry, cache);
            return cache;
        } catch (RuntimeException e) {
            logger.warn("ES|QL external byte cache is disabled: it could not be created", e);
            deleteCacheFile(environment);
            return null;
        }
    }

    private static void deleteCacheFile(NodeEnvironment environment) {
        for (Path path : environment.nodeDataPaths()) {
            try {
                Files.deleteIfExists(path.resolve(CACHE_FILE_NAME));
            } catch (IOException e) {
                logger.warn(() -> "could not delete the unused ES|QL external byte cache file in [" + path + "]", e);
            }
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
    private final AtomicLong fillHeap = new AtomicLong();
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
                Map.entry("fills_refused_for_heap", fillsRefusedForHeap.sum())
            );
        }
    }
}
