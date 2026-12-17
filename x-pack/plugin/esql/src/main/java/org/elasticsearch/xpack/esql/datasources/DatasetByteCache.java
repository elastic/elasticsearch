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
import org.elasticsearch.core.Releasable;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

/**
 * A node-local disk cache for the bytes ES|QL reads from object storage, for every range read that goes through a
 * {@link StorageObject}, whatever the file type. It is a second instance of the blob
 * cache that searchable snapshots and stateless use, with a file of its own, so it can run on the same node as theirs. The cache does
 * not know what it holds: a node that restarts fills it anew.
 *
 * <p>Behind {@link #FEATURE_FLAG}, and off unless {@link #MAX_SIZE} or {@link #MAX_SIZE_RATIO_TO_TOTAL_SPACE} is set as well. What it
 * did is in {@link #counters()}, which it reports to the node's meter registry.
 */
public final class DatasetByteCache implements Releasable {

    private static final Logger logger = LogManager.getLogger(DatasetByteCache.class);

    /**
     * Gates the cache: with the flag off its settings and fill pool are not registered and no cache is built. Snapshot-on,
     * release-off; override in release with {@code -Des.esql_dataset_byte_cache_feature_flag_enabled=true}.
     */
    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("esql_dataset_byte_cache");

    /** The largest the cache file may be; zero, the default, sets no size. */
    public static final Setting<ByteSizeValue> MAX_SIZE = new Setting<>(
        "esql.external.byte_cache.max_size",
        ByteSizeValue.ZERO.getStringRep(),
        s -> ByteSizeValue.parseBytesSizeValue(s, "esql.external.byte_cache.max_size"),
        new Setting.Validator<>() {
            @Override
            public void validate(ByteSizeValue value) {
                if (value.getBytes() < 0) {
                    throw new SettingsException("setting [esql.external.byte_cache.max_size] must be non-negative");
                }
            }

            @Override
            public void validate(ByteSizeValue value, Map<Setting<?>, Object> settings, boolean isPresent) {
                if (value.getBytes() > 0) {
                    rejectMultipleDataPaths("esql.external.byte_cache.max_size", value.getStringRep(), settings);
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
        "esql.external.byte_cache.max_size_ratio_to_total_space",
        "-1",
        s -> Setting.parseDouble(s, -1, Double.MAX_VALUE, "esql.external.byte_cache.max_size_ratio_to_total_space", false),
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
                        "setting [esql.external.byte_cache.max_size_ratio_to_total_space] must be above 0 and at most 1, got ["
                            + value
                            + "]"
                    );
                }
                rejectMultipleDataPaths("esql.external.byte_cache.max_size_ratio_to_total_space", value.toString(), settings);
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
     * The size of one region, the unit the cache allocates and evicts. A miss fetches only the bytes it reads, widened to whole pages,
     * but they hold a whole region, so columnar reads that touch a little of many regions fill a cache of large regions long before its
     * bytes are used. The region size does not change how many requests a miss makes: a cached read that misses makes one request, as
     * it would without the cache.
     */
    public static final Setting<ByteSizeValue> REGION_SIZE = new Setting<>(
        "esql.external.byte_cache.region_size",
        ByteSizeValue.ofMb(4).getStringRep(),
        s -> ByteSizeValue.parseBytesSizeValue(s, "esql.external.byte_cache.region_size"),
        value -> {
            // The blob cache's own checks on its region size, which it reads as an int.
            if (value.getBytes() <= 0 || value.getBytes() > Integer.MAX_VALUE || value.getBytes() % SharedBytes.PAGE_SIZE != 0) {
                throw new SettingsException(
                    "setting [esql.external.byte_cache.region_size] must be greater than zero, at most [{}] bytes and a multiple of [{}], "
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
    static final String CACHE_FILE_NAME = "esql_dataset_cache";

    /** Size of the buffers that copy fetched bytes into the cache file, a multiple of {@link SharedBytes#PAGE_SIZE}. */
    static final int COPY_BUFFER_SIZE = 1 << 20;

    /**
     * The buffer each fill pool thread copies through, as searchable snapshots and stateless keep theirs. The copy runs only on the fill
     * pool, a scaling pool whose idle threads end and take their buffer with them.
     */
    private static final ThreadLocal<ByteBuffer> copyBuffer = ThreadLocal.withInitial(() -> ByteBuffer.allocateDirect(COPY_BUFFER_SIZE));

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
        DatasetByteCache cache = new DatasetByteCache(service, fillExecutor, fillHeap);
        DatasetByteCacheMetrics.register(meterRegistry, cache);
        if (cache.enabled()) {
            logger.info("ES|QL dataset byte cache enabled: size [{}], region size [{}]", size, regionSize);
        }
        return cache;
    }

    private final SharedBlobCacheService<ByteCacheKey> service;
    private final Executor fillExecutor;
    private final long usableCapacity;
    private final Counters counters = new Counters();
    private final long maxFillHeap;
    private final AtomicLong fillHeap = new AtomicLong();

    /**
     * @param maxFillHeap the heap the bytes that misses fetched may hold until they are written to the cache
     */
    DatasetByteCache(SharedBlobCacheService<ByteCacheKey> service, Executor fillExecutor, long maxFillHeap) {
        this.service = service;
        this.fillExecutor = fillExecutor;
        this.maxFillHeap = maxFillHeap;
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

    /** The heap the bytes of misses not yet written to the cache hold now. */
    long fillHeapInUse() {
        return fillHeap.get();
    }

    /** The calling fill pool thread's copy buffer, cleared. */
    static ByteBuffer copyBuffer() {
        return copyBuffer.get().clear();
    }

    /**
     * Run by the fill pool before each copy into the cache file, and only through an assertion, so a test can act while a write is in
     * progress or make it fail; null, and never called with assertions off, in production.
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

    Counters counters() {
        return counters;
    }

    @Override
    public void close() {
        service.close();
    }

    /**
     * What the cache did since the node started: hits, misses, reads that did not go through it, the bytes it served and the bytes it
     * wrote. A miss refused for heap is counted in {@link #fillsRefusedForHeap}, and makes the uncached read.
     */
    static final class Counters {
        final LongAdder asyncHits = new LongAdder();
        final LongAdder asyncMisses = new LongAdder();
        final LongAdder blockingHits = new LongAdder();
        final LongAdder blockingMisses = new LongAdder();
        final LongAdder notCacheable = new LongAdder();
        final LongAdder fillRequests = new LongAdder();
        final LongAdder fillBytes = new LongAdder();
        /** Bytes readers were served from the cache. */
        final LongAdder readBytes = new LongAdder();
        final LongAdder fillsRefusedForHeap = new LongAdder();
        final LongAdder fillsRejected = new LongAdder();

        Map<String, Long> snapshot() {
            return Map.ofEntries(
                Map.entry("async_hits", asyncHits.sum()),
                Map.entry("async_misses", asyncMisses.sum()),
                Map.entry("blocking_hits", blockingHits.sum()),
                Map.entry("blocking_misses", blockingMisses.sum()),
                Map.entry("not_cacheable", notCacheable.sum()),
                Map.entry("fill_requests", fillRequests.sum()),
                Map.entry("fill_bytes", fillBytes.sum()),
                Map.entry("read_bytes", readBytes.sum()),
                Map.entry("fills_refused_for_heap", fillsRefusedForHeap.sum()),
                Map.entry("fills_rejected", fillsRejected.sum())
            );
        }
    }
}
