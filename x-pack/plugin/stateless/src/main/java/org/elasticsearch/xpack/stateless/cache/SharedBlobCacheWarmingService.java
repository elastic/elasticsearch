/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.IOContext;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceAlreadyUploadedException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.action.support.RefCountingRunnable;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.ThreadedActionListener;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.SettingsException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.PrioritizedThrottledAsyncTaskRunner;
import org.elasticsearch.common.util.concurrent.ThrottledTaskRunner;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.LuceneFilesExtensions;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.metric.DoubleHistogram;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongUpDownCounter;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReader;
import org.elasticsearch.xpack.stateless.cache.reader.LazyRangeMissingHandler;
import org.elasticsearch.xpack.stateless.cache.reader.SequentialRangeMissingHandler;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.VirtualBatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.lucene.BlobCacheIndexInput;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.FileCacheKey;
import org.elasticsearch.xpack.stateless.lucene.IndexBlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.utils.IndexingShardWarmingComparator;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.elasticsearch.blobcache.common.BlobCacheBufferedIndexInput.BUFFER_SIZE;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING;
import static org.elasticsearch.blobcache.shared.SharedBytes.MAX_BYTES_PER_WRITE;
import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.xpack.stateless.commits.BccUploadMetrics.BCC_SIZE_ATTRIBUTE_KEY;
import static org.elasticsearch.xpack.stateless.commits.BccUploadMetrics.bccSizeBucket;

public class SharedBlobCacheWarmingService {

    public enum Type {
        INDEXING_EARLY(true, Priority.HIGH),
        INDEXING(true, Priority.HIGH),
        INDEXING_MERGE(false, Priority.LOW),
        // search shard recovery doesn't guarantee that all of region 0 has been cached, because header reads served from
        // index shards are served at page rather than region granularity.
        SEARCH(false, Priority.NORMAL),
        HOLLOWING(true, Priority.NORMAL),
        UNHOLLOWING(true, Priority.NORMAL),
        INDEXING_BCC_HEADER_PREWARM(false, Priority.HIGH);

        final boolean skipsWarmingForRegion0Locations;

        /// Priority of a warming task where a task with higher priority is warmed before a task with lower priority
        /// (see [AbstractWarmingTask#compareTo] and [PrioritizedThrottledAsyncTaskRunner]).
        /// All types have NORMAL priority except [Type#INDEXING_BCC_HEADER_PREWARM], [Type#INDEXING_EARLY], and [Type#INDEXING] that
        /// have HIGH priority, and [Type#INDEXING_MERGE] that has LOW priority.
        /// [Type#INDEXING_BCC_HEADER_PREWARM] and [Type#INDEXING] are HIGH because both are on the hot path of a relocation: region-0
        /// warming precedes the BCC header reads, and [Type#INDEXING] warms metadata that may reside outside region 0 but is still
        /// needed to open the engine. [Type#INDEXING_EARLY] is HIGH as well: it is not on the hot path itself, but it warms the same
        /// files ahead of the handoff, so if little has changed on the source it can reduce the handoff time.
        enum Priority {
            LOW(0),
            NORMAL(1),
            HIGH(2);

            private final int value;

            Priority(int value) {
                this.value = value;
            }

            /// returns true if task with priority `this` is to be warmed before a task of priority `that`
            /// e.g., `HIGH.isHigherThan(LOW)` returns true and `NORMAL.isHigherThan(NORMAL)` returns false
            boolean isHigherThan(Priority that) {
                return value > that.value;
            }
        }

        final Priority priority;

        Type(boolean skipsWarmingForRegion0Locations, Priority priority) {
            this.skipsWarmingForRegion0Locations = skipsWarmingForRegion0Locations;
            this.priority = priority;
        }
    }

    static final String SEARCH_RECOVERY_LOG_FIELD_PREFIX = "elasticsearch.search_recovery.";
    public static final String BLOB_CACHE_WARMING_PAGE_ALIGNED_BYTES_TOTAL_METRIC = "es.blob_cache_warming.page_aligned_bytes.total";
    public static final String BLOB_CACHE_WARMING_ID_LOOKUP_PREWARM_REQS_TOTAL_METRIC =
        "es.blob_cache_warming.id_lookup_prewarm_reqs.total";
    public static final String SEARCH_RECOVERY_WARM_DURATION_METRIC = "es.blob_cache_warming.search_recovery.warm_duration.histogram";
    public static final String SEARCH_RECOVERY_WAIT_DURATION_METRIC =
        "es.blob_cache_warming.search_recovery.wait_for_resume_duration.histogram";
    public static final String SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY = "es_search_recovery_wait_outcome";
    public static final String BLOB_CACHE_WARMING_DURATION_METRIC = "es.blob_cache_warming.duration.histogram";
    public static final String BLOB_CACHE_WARMING_RATIO_METRIC = "es.blob_cache_warming.ratio.histogram";
    public static final String BLOB_CACHE_WARMING_REQUESTED_BYTES_TOTAL_METRIC = "es.blob_cache_warming.requested_bytes.total";
    public static final String WARMING_TYPE_ATTRIBUTE_KEY = "es_warming_type";
    public static final String BLOB_CACHE_WARMING_BCC_BLOBS_ENQUEUED_CURRENT_METRIC = "es.blob_cache_warming.bcc_blobs.enqueued.current";
    public static final String BLOB_CACHE_WARMING_BCC_BLOBS_RUNNING_CURRENT_METRIC = "es.blob_cache_warming.bcc_blobs.running.current";
    public static final String BLOB_CACHE_WARMING_BCC_BLOBS_DONE_TOTAL_METRIC = "es.blob_cache_warming.bcc_blobs.done.total";

    /**
     * Why {@link #warmCacheForSearchShardRecovery} stopped waiting and resumed recovery, recorded as an attribute on
     * {@link #SEARCH_RECOVERY_WAIT_DURATION_METRIC}.
     */
    public enum SearchRecoveryWaitOutcome {
        /** {@link SearchRecoveryTimeout#awaitWarming()} was {@code false}: recovery never waited, warming ran fire-and-forget. */
        NO_WAIT,
        /** The timeout scheduled by {@link #searchRecoveryWarmingListener} elapsed before warming finished.
         * Warming continues alongside recovery.
         **/
        TIMEOUT,
        /** Warming completed before the deadline timeout elapsed, and then recovery started immediately. */
        WARMING_COMPLETE
    }

    /** Region of a blob **/
    private record BlobRegion(BccBlob blob, int region) {}

    /** Range of a blob to warm in cache, with a listener to complete once it is warmed **/
    private record BlobRange(BlobLocation blobLocation, long position, long length, long timestampMillis, ActionListener<Void> listener)
        implements
            Comparable<BlobRange> {

        /**
         * Ranges are ordered by decreasing positions in order to fetch them backwards: when fetched from indexing shards, ranges are
         * rounded down more aggressively. By ordering them in backward order, we try to avoid small page aligned forward reads.
         **/
        private static final Comparator<BlobRange> COMPARATOR = Comparator.comparingLong(BlobRange::position).reversed();

        @Override
        public int compareTo(BlobRange other) {
            return COMPARATOR.compare(this, other);
        }
    }

    /** Queue of ranges to warm for a blob region **/
    private static class BlobRangesQueue {

        private final BlobRegion blobRegion;
        private final PriorityBlockingQueue<BlobRange> queue = new PriorityBlockingQueue<>();
        private final AtomicInteger counter = new AtomicInteger();
        private final AtomicLong maxBlobLength = new AtomicLong();

        BlobRangesQueue(BlobRegion blobRegion) {
            this.blobRegion = Objects.requireNonNull(blobRegion);
        }

        /**
         * Adds a range to warm in cache for the current blob region, returning {@code true} if a warming task must be created to warm the
         * range.
         *
         * @param blobLocation    the blob location of the file
         * @param position        the position in the blob where warming must start
         * @param length          the length of bytes to warm
         * @param timestampMillis the representative data timestamp to stamp on the warmed cache region for this file
         * @param listener        the listener to complete once the range is warmed
         * @return {@code true} if a warming task must be created to warm the range, {@code false} otherwise
         */
        private boolean add(BlobLocation blobLocation, long position, long length, long timestampMillis, ActionListener<Void> listener) {
            maxBlobLength.accumulateAndGet(blobLocation.offset() + blobLocation.fileLength(), Math::max);
            queue.add(new BlobRange(blobLocation, position, length, timestampMillis, listener));
            return counter.incrementAndGet() == 1;
        }
    }

    private static final Logger logger = LogManager.getLogger(SharedBlobCacheWarmingService.class);

    public static final String PREWARMING_RANGE_MINIMIZATION_STEP_SETTING_NAME = "stateless.blob_cache_warming.minimization_step";
    public static final Setting<ByteSizeValue> PREWARMING_RANGE_MINIMIZATION_STEP = new Setting<>(
        PREWARMING_RANGE_MINIMIZATION_STEP_SETTING_NAME,
        settings -> ByteSizeValue.ofBytes(SHARED_CACHE_RANGE_SIZE_SETTING.get(settings).getBytes() / 4).getStringRep(),
        s -> ByteSizeValue.parseBytesSizeValue(s, PREWARMING_RANGE_MINIMIZATION_STEP_SETTING_NAME),
        new Setting.Validator<>() {
            @Override
            public void validate(ByteSizeValue value) {
                if (value.getBytes() < 0) {
                    throw new SettingsException("setting [{}] must be non-negative", PREWARMING_RANGE_MINIMIZATION_STEP_SETTING_NAME);
                }
                if (value.getBytes() % SharedBytes.PAGE_SIZE != 0L) {
                    throw new SettingsException(
                        "setting [{}] must be integer multiple of {}",
                        PREWARMING_RANGE_MINIMIZATION_STEP_SETTING_NAME,
                        SharedBytes.PAGE_SIZE
                    );
                }
            }

            @Override
            public void validate(ByteSizeValue value, Map<Setting<?>, Object> settings) {
                final ByteSizeValue rangeSize = (ByteSizeValue) settings.get(SHARED_CACHE_RANGE_SIZE_SETTING);
                if (rangeSize.getBytes() % value.getBytes() != 0L) {
                    throw new SettingsException(
                        "setting [{}] must be integer multiple of setting [{}]",
                        SHARED_CACHE_RANGE_SIZE_SETTING.getKey(),
                        PREWARMING_RANGE_MINIMIZATION_STEP_SETTING_NAME
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = List.of(SHARED_CACHE_RANGE_SIZE_SETTING);
                return settings.iterator();
            }
        },
        Setting.Property.NodeScope
    );

    public static final Setting<Boolean> PREWARM_INDEX_SHARD_FOR_ID_LOOKUPS_SETTING = Setting.boolSetting(
        "stateless.blob_cache_warming.prewarm_index_shard_for_id_lookups",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final String SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME = "stateless.search.offline_warming";
    public static final Setting<Boolean> SEARCH_OFFLINE_WARMING_ENABLED_SETTING = Setting.boolSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );
    public static final Setting<Boolean> SEARCH_OFFLINE_WARMING_PREFETCH_COMMITS_ENABLED_SETTING = Setting.boolSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".prefetch_commits.enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * When search shard recovery waits for blob cache warming on a <strong>relocation target</strong> whose source is not shutting down,
     * and <strong>some search node</strong> holding shards is shutting down, the maximum time to wait before resuming recovery anyway.
     * Non-relocation recoveries do not use this setting.
     */
    public static final Setting<TimeValue> SEARCH_RECOVERY_WARMING_TIMEOUT_RELOCATION_WITH_SHUTDOWN_SETTING = Setting.timeSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".recovery_warming_timeout_relocation_with_shutdown",
        TimeValue.timeValueSeconds(60),
        TimeValue.ZERO,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Same situation as {@link #SEARCH_RECOVERY_WARMING_TIMEOUT_RELOCATION_WITH_SHUTDOWN_SETTING} (relocation target, source not shutting
     * down) but when <strong>no</strong> search node holding shards is shutting down.
     */
    public static final Setting<TimeValue> SEARCH_RECOVERY_WARMING_TIMEOUT_RELOCATION_SETTING = Setting.timeSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".recovery_warming_timeout_relocation",
        TimeValue.timeValueMinutes(5),
        TimeValue.ZERO,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * When the shard is <strong>not</strong> a relocation target, no search node holding shards is shutting down, and another active copy
     * of the shard exists in the routing table, the maximum time to wait for cache warming before resuming recovery.
     */
    public static final Setting<TimeValue> SEARCH_RECOVERY_WARMING_TIMEOUT_NON_RELOCATION_SETTING = Setting.timeSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".recovery_warming_timeout_non_relocation",
        TimeValue.timeValueMinutes(5),
        TimeValue.ZERO,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * When the recovering shard is a resharding split target and no active shutdown nodes are present, the maximum time to wait for cache
     * warming before resuming recovery. Should be set at least 5 seconds less than
     * {@link org.elasticsearch.xpack.stateless.reshard.SplitTargetService#RESHARD_SPLIT_SEARCH_SHARDS_ONLINE_TIMEOUT}, which is the
     * deadline by which the target shard must go GREEN before the SPLIT state is published without it — without warming, searches against
     * the target immediately after SPLIT are slow until the cache warms on demand. The default (25 s) matches the 30 s online-timeout
     * default minus 5 s.
     */
    public static final Setting<TimeValue> SEARCH_RECOVERY_WARMING_TIMEOUT_RESHARD_TARGET_SETTING = Setting.timeSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".recovery_warming_timeout_reshard_target",
        TimeValue.timeValueSeconds(25),
        TimeValue.ZERO,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Upper bound on the SIGTERM grace period from shutdown metadata used when computing the shutdown deadline for relocation-source
     * warming timeouts. The effective grace is {@code min(metadata grace, this cap)} so long cluster grace periods do not dominate the
     * calculation (defaults to 14 minutes, i.e. just-in-time for CSP timeout).
     */
    public static final Setting<TimeValue> SEARCH_RECOVERY_WARMING_GRACE_PERIOD_CAP_SETTING = Setting.timeSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".recovery_warming_grace_period_cap",
        TimeValue.timeValueMinutes(14),
        TimeValue.ZERO,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Factor applied to the equal per-shard share of remaining shutdown time when the relocation source is shutting down (SIGTERM with
     * grace period).
     */
    public static final Setting<Double> SEARCH_RECOVERY_WARMING_SOURCE_SHUTDOWN_SHARE_FACTOR_SETTING = Setting.doubleSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".recovery_warming_source_shutdown_share_factor",
        // we allow up to 32 concurrent recoveries on the search tier, so we can increase this or make it adaptive
        // keeping it conservative initially.
        1,
        0.0,
        32.0,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Fraction of the total shared blob cache capacity assumed to be devoted to search shard warming across all concurrently warming
     * shards on this node. Used as a throughput proxy when computing the data-volume-proportional warming timeout: a shard whose
     * {@code endTargetsToWarm} bytes represent {@code r} of this budget is allocated {@code r * remaining} of the shutdown grace period.
     */
    public static final Setting<Double> SEARCH_RECOVERY_WARMING_CACHE_RATIO_SETTING = Setting.doubleSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".recovery_warming_cache_ratio",
        0.5,
        0.0,
        1.0,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /// When computing the equal-share warming timeout for a relocation whose source is shutting down, exclude shards on the source
    /// that are relocating to a different target from the per-shard divisor.
    public static final Setting<Boolean> SEARCH_RECOVERY_WARMING_FILTER_SOURCE_SHARDS_BY_TARGET_SETTING = Setting.boolSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".recovery_warming_filter_source_shards_by_target",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /// Whether the warming tasks of a search shard recovery of the same priority are ordered by their offset in their blob, so that the
    /// tasks at the start of a blob go before the ones deeper in a blob. When disabled, the tasks of the same priority run in the order
    /// they were created.
    ///
    /// Only the tasks of a search shard recovery have a blob offset, the tasks of the other warmings (including [Type#HOLLOWING] and
    /// [Type#UNHOLLOWING], which have the same priority as [Type#SEARCH]) have the offset 0. As the offset is a sort key, when enabled
    /// these tasks go before the tasks of a search shard recovery that are past the first cache region, whenever they were created, and
    /// keep the order they were created in among themselves. A comparison that ignored the offset for the tasks of different types
    /// would not be a consistent order, which a priority queue requires.
    ///
    /// When enabled, the offline warming of a blob is also split in one task per cache region, as a task of the whole range of a blob is
    /// ordered by its start, which is always 0, and keeps its slot until the whole range is warmed. The tasks of a blob are created one
    /// after the other, at most [#WARM_BYTE_RANGE_PER_FILE_CONCURRENCY_SETTING] at a time, so the tasks queued do not grow with the size
    /// of the blob. The metrics counting the offline warming of the blobs, like [#BLOB_CACHE_WARMING_BCC_BLOBS_ENQUEUED_CURRENT_METRIC],
    /// still count the blobs, not these tasks.
    ///
    /// The value of the setting is read when a task is created, and the task keeps the key it was ordered by. The [#warmingTaskRunner]
    /// queue orders a task when it is inserted, so the key of a queued task must not change. When the setting is changed, the tasks
    /// that are already created are not reordered: it applies to the tasks created after the change.
    public static final Setting<Boolean> ORDER_WARMING_TASKS_BY_BLOB_OFFSET_SETTING = Setting.boolSetting(
        "stateless.blob_cache_warming.order_tasks_by_blob_offset",
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<ByteSizeValue> UPLOAD_PREWARM_MAX_SIZE_SETTING = Setting.byteSizeSetting(
        "stateless.blob_cache_warming.upload_prewarm_max_size",
        ByteSizeValue.ofMb(16),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Sizes the throttled task runner used by {@link AbstractWarmer.WarmBlobByteRangeTask} to fetch byte ranges into the cache, relative to
     * the size of the prewarm thread pool. The resulting throttle limit is rounded down and capped to a minimum of 1, so even with a value
     * of 0 we still allow one in-flight fetch. Throttling these fetches prevents the byte-range warming path from saturating the prewarm
     * thread pool and starving other prewarming work.
     */
    public static final Setting<Double> WARM_BYTE_RANGE_THROTTLE_RATIO_SETTING = Setting.doubleSetting(
        "stateless.blob_cache_warming.warm_byte_range_throttle_ratio",
        0.5,
        0.0,
        Setting.Property.NodeScope
    );

    /**
     * Maximum number of page-fetch tasks a single file may have concurrently queued in the central
     * {@link #warmByteRangeThrottledTaskRunner}. Keeping this at 1 ensures that later-starting files get their
     * early pages cached before the warming timeout, because no single file can monopolise the central queue.
     * Raise this value if the per-file serialisation becomes a throughput bottleneck.
     *
     * <p>
     * When {@link #ORDER_WARMING_TASKS_BY_BLOB_OFFSET_SETTING} is enabled, the offline warming of a blob is done by one task for each
     * cache region, and this is the number of these tasks that a blob has at a time, so the number of its regions that are warmed at the
     * same time. The limit then applies to the tasks of the blob, and the per-file limit has nothing more to limit as a task warms a
     * single region.
     * </p>
     */
    public static final Setting<Integer> WARM_BYTE_RANGE_PER_FILE_CONCURRENCY_SETTING = Setting.intSetting(
        "stateless.blob_cache_warming.warm_byte_range_per_file_concurrency",
        1,
        1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    private final StatelessSharedBlobCacheService cacheService;
    private final ThreadPool threadPool;
    private final Executor fetchExecutor;
    private final Executor uploadPrewarmFetchExecutor;
    private final PrioritizedThrottledAsyncTaskRunner<AbstractWarmingTask> warmingTaskRunner;
    private final AtomicLong warmingTaskNumber;
    private final Executor readCommitsForSearchWarmingExecutor;
    private final ThrottledTaskRunner cfeThrottledTaskRunner;
    private final ThrottledTaskRunner warmByteRangeThrottledTaskRunner;
    private final LongCounter cacheWarmingPageAlignedBytesTotalMetric;
    private final LongCounter idLookupPrewarmReqsTotalMetric;
    private final DoubleHistogram searchRecoveryWarmDurationMetric;
    private final DoubleHistogram searchRecoveryWaitDurationMetric;
    private final DoubleHistogram warmingDurationMetric;
    private final DoubleHistogram warmingRatioMetric;
    private final LongUpDownCounter enqueuedBccBlobsMetric;
    private final LongUpDownCounter runningBccBlobsMetric;
    private final LongCounter doneBccBlobsMetric;
    private final LongCounter warmingRequestedBytesTotalMetric;
    private final long prewarmingRangeMinimizationStep;
    private volatile boolean prefetchCommitsForSearchShardRecovery;
    private volatile boolean searchOfflineWarmingEnabled;
    private volatile boolean orderWarmingTasksByBlobOffsetEnabled;
    private volatile boolean prewarmIndexShardForIdLookupsEnabled;
    private volatile long maxUploadPrewarmSize;
    private volatile int warmByteRangePerFileConcurrency;
    private final SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService;

    /// Shards whose search recovery is currently blocked waiting for warming (see [#searchRecoveryWarmingListener]). The warming only
    /// honours a direct recovery cancellation for these shards: once the recovery has resumed (warming completed, timed out
    /// or failed) it may no longer notice a cancellation, so a late one must not leave the shard that goes on to start with a colder cache.
    /// Held in the service rather than passed down so as not to change the signatures of the many `warmCache` overrides.
    // package-private for tests
    final Set<IndexShard> shardsAwaitingRecoveryWarming = ConcurrentCollections.newConcurrentSet();

    public SharedBlobCacheWarmingService(
        StatelessSharedBlobCacheService cacheService,
        ThreadPool threadPool,
        TelemetryProvider telemetryProvider,
        ClusterSettings clusterSettings,
        SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
    ) {
        this.cacheService = cacheService;
        this.threadPool = threadPool;
        this.fetchExecutor = threadPool.executor(StatelessThreadPools.PREWARM_THREAD_POOL);
        this.uploadPrewarmFetchExecutor = threadPool.executor(StatelessThreadPools.UPLOAD_PREWARM_THREAD_POOL);

        // the PREWARM_THREAD_POOL does the actual work but we want to limit the number of prewarming tasks in flight at once so that each
        // one completes sooner, so we use a ThrottledTaskRunner. The throttle limit is a little more than the threadpool size just to avoid
        // having the PREWARM_THREAD_POOL stall while the next task is being queued up
        this.warmingTaskRunner = new PrioritizedThrottledAsyncTaskRunner<>(
            "prewarming_cache",
            1 + threadPool.info(StatelessThreadPools.PREWARM_THREAD_POOL).getMax(),
            threadPool.generic(), // TODO should be DIRECT, forks to the fetch pool pretty much straight away, but see ES-8448
            telemetryProvider.getMeterRegistry(),
            threadPool::relativeTimeInNanos
        );
        this.warmingTaskNumber = new AtomicLong(0);
        this.readCommitsForSearchWarmingExecutor = runnable -> warmingTaskRunner.enqueueTask(
            // We know this is always used with SEARCH type.
            new AbstractWarmingTask(Type.SEARCH, warmingTaskNumber.getAndIncrement()) {
                @Override
                public void onResponse(Releasable releasable) {
                    try (releasable) {
                        runnable.run();
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    // Only rejections caused by the shutdown of the thread pool should be possible here.
                    logger.warn("Failed to submit task to warmingTaskRunner", e);
                }
            }
        );
        // We fork cfe prewarming to the generic pool to avoid blocking stateless_fill_vbcc_cache threads,
        // since their completion can also happen on that pool (and it is sized only for copying prefilled buffers to disk).
        // We have to throttle it, so we do not potentially overload the generic pool with I/O tasks.
        this.cfeThrottledTaskRunner = new ThrottledTaskRunner("cfe-prewarming-cache", 2, threadPool.generic());
        // Throttle byte-range warming fetches so they don't saturate the PREWARM_THREAD_POOL and starve other prewarming work.
        final int prewarmMax = threadPool.info(StatelessThreadPools.PREWARM_THREAD_POOL).getMax();
        final int warmByteRangeThrottleLimit = Math.max(
            1,
            (int) (prewarmMax * clusterSettings.get(WARM_BYTE_RANGE_THROTTLE_RATIO_SETTING))
        );
        this.warmByteRangeThrottledTaskRunner = new ThrottledTaskRunner(
            "warm-byte-range-prewarming-cache",
            warmByteRangeThrottleLimit,
            fetchExecutor
        );
        this.cacheWarmingPageAlignedBytesTotalMetric = telemetryProvider.getMeterRegistry()
            .registerLongCounter(BLOB_CACHE_WARMING_PAGE_ALIGNED_BYTES_TOTAL_METRIC, "Total bytes warmed in cache", "bytes");
        this.idLookupPrewarmReqsTotalMetric = telemetryProvider.getMeterRegistry()
            .registerLongCounter(BLOB_CACHE_WARMING_ID_LOOKUP_PREWARM_REQS_TOTAL_METRIC, "Total id lookup prewarm requests", "unit");
        // these use a "double" histogram with the "second" time unit (rather than a "long" histogram with a "millisecond" time unit),
        // because the default bucket limits set by the APM agent for histograms are very low (max is 131072)
        this.searchRecoveryWarmDurationMetric = telemetryProvider.getMeterRegistry()
            .registerDoubleHistogram(
                SEARCH_RECOVERY_WARM_DURATION_METRIC,
                "Time taken for blob cache warming to complete during search shard recovery",
                "s"
            );
        this.searchRecoveryWaitDurationMetric = telemetryProvider.getMeterRegistry()
            .registerDoubleHistogram(
                SEARCH_RECOVERY_WAIT_DURATION_METRIC,
                "Time search shard recovery waited for blob cache warming before resuming",
                "s"
            );
        this.warmingDurationMetric = telemetryProvider.getMeterRegistry()
            .registerDoubleHistogram(
                BLOB_CACHE_WARMING_DURATION_METRIC,
                "Time taken for a blob cache warming operation to complete, broken down by [" + WARMING_TYPE_ATTRIBUTE_KEY + "]",
                "s"
            );
        this.warmingRatioMetric = telemetryProvider.getMeterRegistry()
            .registerDoubleHistogram(
                BLOB_CACHE_WARMING_RATIO_METRIC,
                "The warming ratio (between 0.0 and 1.0) of bcc blobs, broken down by the [" + BCC_SIZE_ATTRIBUTE_KEY + "] size bucket",
                "1",
                List.of(0.0, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 1.0)
            );
        this.enqueuedBccBlobsMetric = telemetryProvider.getMeterRegistry()
            .registerLongUpDownCounter(
                BLOB_CACHE_WARMING_BCC_BLOBS_ENQUEUED_CURRENT_METRIC,
                "Number of BCC blobs currently enqueued for warming, waiting to be picked up by the warming executor",
                "count"
            );
        this.runningBccBlobsMetric = telemetryProvider.getMeterRegistry()
            .registerLongUpDownCounter(
                BLOB_CACHE_WARMING_BCC_BLOBS_RUNNING_CURRENT_METRIC,
                "Number of BCC blobs currently warming (picked up by the executor but not yet warmed to the desired ratio)",
                "count"
            );
        this.doneBccBlobsMetric = telemetryProvider.getMeterRegistry()
            .registerLongCounter(
                BLOB_CACHE_WARMING_BCC_BLOBS_DONE_TOTAL_METRIC,
                "Total number of BCC blobs warmed (includes cancelled tasks)",
                "count"
            );
        this.warmingRequestedBytesTotalMetric = telemetryProvider.getMeterRegistry()
            .registerLongCounter(
                BLOB_CACHE_WARMING_REQUESTED_BYTES_TOTAL_METRIC,
                "Total byte range length requested for offline blob cache warming, broken down by the ["
                    + BCC_SIZE_ATTRIBUTE_KEY
                    + "] size bucket",
                "bytes"
            );
        this.prewarmingRangeMinimizationStep = clusterSettings.get(PREWARMING_RANGE_MINIMIZATION_STEP).getBytes();
        clusterSettings.initializeAndWatch(
            SEARCH_OFFLINE_WARMING_PREFETCH_COMMITS_ENABLED_SETTING,
            value -> this.prefetchCommitsForSearchShardRecovery = value
        );
        clusterSettings.initializeAndWatch(SEARCH_OFFLINE_WARMING_ENABLED_SETTING, value -> {
            logger.info("Search shards offline warming feature is now {}", value ? "enabled" : "disabled");
            this.searchOfflineWarmingEnabled = value;
        });
        clusterSettings.initializeAndWatch(
            ORDER_WARMING_TASKS_BY_BLOB_OFFSET_SETTING,
            value -> this.orderWarmingTasksByBlobOffsetEnabled = value
        );
        clusterSettings.initializeAndWatch(UPLOAD_PREWARM_MAX_SIZE_SETTING, value -> this.maxUploadPrewarmSize = value.getBytes());
        clusterSettings.initializeAndWatch(
            PREWARM_INDEX_SHARD_FOR_ID_LOOKUPS_SETTING,
            value -> this.prewarmIndexShardForIdLookupsEnabled = value
        );
        this.searchRecoveryTimeoutCalculationService = searchRecoveryTimeoutCalculationService;
        clusterSettings.initializeAndWatch(
            WARM_BYTE_RANGE_PER_FILE_CONCURRENCY_SETTING,
            value -> this.warmByteRangePerFileConcurrency = value
        );
    }

    public void warmCacheBeforeUpload(VirtualBatchedCompoundCommit vbcc, ActionListener<Void> listener) {
        assert vbcc.isFrozen();
        long totalSizeInBytes = vbcc.getTotalSizeInBytes();
        long warmSize = Math.min(totalSizeInBytes, maxUploadPrewarmSize);
        var cacheKey = new FileCacheKey(vbcc.getShardId(), vbcc.getPrimaryTermAndGeneration().primaryTerm(), vbcc.getBlobName());
        int endingRegion = cacheService.getEndingRegion(warmSize);
        int regionSize = cacheService.getRegionSize();

        try (var listeners = new RefCountingListener(listener.map(ignored -> null))) {
            for (int region = 0; region <= endingRegion; region++) {
                final long regionOffset = (long) region * regionSize;
                cacheService.maybeFetchRegion(
                    cacheKey,
                    region,
                    // this length is not used since we overload computeCacheFileRegionSize in StatelessSharedBlobCacheService to
                    // fully utilize each region. So we just pass it with a value that covers the current region.
                    totalSizeInBytes,
                    (channel, channelPos, streamFactory, relativePos, len, progressUpdater, completionListener) -> ActionListener
                        .completeWith(completionListener, () -> {
                            assert streamFactory == null : streamFactory;
                            try (OutputStream output = new OutputStream() {

                                private final ByteBuffer byteBuffer = writeBuffer.get();
                                private int bytesFlushed = 0;

                                @Override
                                public void write(int b) throws IOException {
                                    byteBuffer.put((byte) b);
                                    if (byteBuffer.hasRemaining() == false) {
                                        doFlush(false);
                                    }
                                }

                                @Override
                                public void write(byte[] b, int off, int len) throws IOException {
                                    int toWrite = len;
                                    while (toWrite > 0) {
                                        int toPut = Math.min(byteBuffer.remaining(), toWrite);
                                        byteBuffer.put(b, off + (len - toWrite), toPut);
                                        toWrite -= toPut;
                                        if (byteBuffer.hasRemaining() == false) {
                                            doFlush(false);
                                        }
                                    }
                                }

                                // We don't override the flush method as we only want to do cache aligned flushes - when the buffer is
                                // full or on close.
                                private void doFlush(boolean closeFlush) throws IOException {
                                    int position = byteBuffer.position();
                                    var bytesCopied = SharedBytes.copyBufferToCacheFileAligned(
                                        channel,
                                        bytesFlushed + channelPos,
                                        byteBuffer
                                    );
                                    bytesFlushed += bytesCopied;
                                    assert closeFlush || bytesCopied == position : bytesCopied + " != " + position;
                                    assert closeFlush || position % SharedBytes.PAGE_SIZE == 0;
                                    assert position > 0;
                                }

                                @Override
                                public void close() throws IOException {
                                    if (byteBuffer.position() > 0) {
                                        doFlush(true);
                                    }
                                    assert byteBuffer.position() == 0;
                                    progressUpdater.accept(bytesFlushed);
                                }
                            }) {
                                long absolutePos = regionOffset + relativePos;
                                vbcc.getBytesByRange(absolutePos, Math.toIntExact(Math.min(len, totalSizeInBytes - regionOffset)), output);
                                return null;
                            }
                        }),
                    uploadPrewarmFetchExecutor,
                    // This is only executed by indexing shards, while cache-region timestamps are implemented only for search shards
                    SharedBlobCacheService.UNKNOWN_TIMESTAMP,
                    listeners.acquire().map(b -> null)
                );
            }
        }
    }

    public void warmCacheForMerge(
        String mergeId,
        ShardId shardId,
        Store store,
        MergePolicy.OneMerge merge,
        Function<String, BlobLocation> blobLocationResolver
    ) {
        warmCacheMerge(mergeId, shardId, store, merge.segments, blobLocationResolver, merge::isAborted, ActionListener.noop());
    }

    protected void warmCacheMerge(
        String mergeId,
        ShardId shardId,
        Store store,
        List<SegmentCommitInfo> segmentsToMerge,
        Function<String, BlobLocation> blobLocationResolver,
        BooleanSupplier mergeCancelled,
        ActionListener<Void> listener
    ) {
        Type type = Type.INDEXING_MERGE;
        if (store.isClosing() || store.tryIncRef() == false) {
            listener.onFailure(new AlreadyClosedException("Failed to warm cache [" + type + "] for " + shardId + ", store is closing"));
        } else {
            boolean success = false;
            try {
                WarmingRun warmingRun = new WarmingRun(
                    type,
                    shardId,
                    "merge=" + mergeId,
                    Map.of("prewarming_type", type.name(), "es_prewarming_type", type.name(), WARMING_TYPE_ATTRIBUTE_KEY, "merge")
                );
                Set<String> filesToWarm = new HashSet<>();
                final Map<String, BlobLocation> fileLocations = new HashMap<>();

                for (SegmentCommitInfo segmentCommitInfo : segmentsToMerge) {
                    try {
                        try {
                            filesToWarm.addAll(segmentCommitInfo.files());
                        } catch (ConcurrentModificationException e) {
                            // SegmentCommitInfo.files() iterates over internal HashMaps (e.g. dvUpdatesFiles) that
                            // can be concurrently modified by IndexWriter (e.g. when applying soft-delete DV updates
                            // during refresh). The modification is very brief so a retry is very likely to succeed.
                            try {
                                filesToWarm.addAll(segmentCommitInfo.files());
                            } catch (ConcurrentModificationException e2) {
                                filesToWarm.addAll(segmentCommitInfo.info.files());
                            }
                        }
                    } catch (IOException e) {
                        listener.onFailure(e);
                        return;
                    }
                }

                for (String fileToWarm : filesToWarm) {
                    // File might not be uploaded yet
                    BlobLocation location = blobLocationResolver.apply(fileToWarm);
                    if (location != null) {
                        fileLocations.put(fileToWarm, location);
                    }
                }
                success = true;
                try (
                    var warmer = new MergeWarmer(
                        warmingRun,
                        store::isClosing,
                        fileLocations,
                        segmentsToMerge.size(),
                        mergeCancelled,
                        BlobStoreCacheDirectory.unwrapDirectory(store.directory()),
                        ActionListener.runAfter(listener, store::decRef)
                    )
                ) {
                    warmer.run();
                }
            } finally {
                if (success == false) {
                    store.decRef();
                }
            }

        }

    }

    /**
     * Warms the cache to optimize cache hits during the recovery or unhollowing. The warming happens concurrently
     * with the recovery or the unhollowing and doesn't block it.
     *
     * <p>
     * Warming runs concurrently with recovery unless the caller waits on {@code listener}; use {@link ActionListener#noop()} when
     * completion does not need to be observed.
     * </p>
     *
     * <p>
     * This method uses the list of files of the recovered commit to identify which region(s) of the compound commit blob are likely to be
     * accessed first. It then tries to fetch every region to write them in cache. Note that regions are fetched completely, ie not only the
     * parts required for accessing one or more files. If the cache is under contention then one or more regions may be skipped and not
     * warmed up. If a region is pending to be written to cache by another thread, the warmer skips the region and starts warming the next
     * one; only {@link Type#SEARCH} warming waits for such regions before completing (see {@link AbstractWarmer#awaitPendingFills}).
     * </p>
     *
     * @param type a type of which warming this is (to distinguish between the many that may be performed in log messages)
     * @param indexShard the shard to warm in cache
     * @param commit the commit to be recovered
     */
    public void warmCacheForShardRecoveryOrUnhollowing(
        Type type,
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        ActionListener<Void> listener
    ) {
        warmCache(type, indexShard, commit, directory, null, null, false, listener);
    }

    public void warmCacheForShardRecoveryOrUnhollowing(
        Type type,
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        boolean preWarmForIdLookup,
        ActionListener<Void> listener
    ) {
        warmCache(type, indexShard, commit, directory, null, null, preWarmForIdLookup, listener);
    }

    /**
     * Search shard recovery path: warms the blob cache for the recovered commit and completes {@code resumeRecoveryListener} when recovery
     * may proceed. When {@code endTargetsToWarm} is non-null (internal replicated-files path),
     * {@link SearchRecoveryTimeoutCalculationService#searchRecoveryTimeout} decides whether to wait for warming up to a timeout;
     * otherwise recovery resumes as soon as warming has been scheduled (fire-and-forget via {@link ActionListener#noop()}).
     * {@code sourceShardWarmingInfo} is the shutting-down relocation source's answer for the warm-amount heuristic, if any.
     *
     * Notice that this may synchronously invoke the listener.
     */
    public void warmCacheForSearchShardRecovery(
        Supplier<ClusterState> clusterStateSupplier,
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        WarmingRatioProvider warmingRatioProvider,
        @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
        SourceShardWarmingInfo sourceShardWarmingInfo,
        ActionListener<Void> resumeRecoveryListener
    ) {
        final long totalBytesToWarm = totalBytesToWarm(endTargetsToWarm);
        final SearchRecoveryTimeout plan = endTargetsToWarm != null
            ? searchRecoveryTimeoutCalculationService.searchRecoveryTimeout(
                clusterStateSupplier.get(),
                indexShard,
                totalBytesToWarm,
                null,
                sourceShardWarmingInfo
            )
            : SearchRecoveryTimeout.skip();
        if (plan.awaitWarming()) {
            assert endTargetsToWarm != null;
            warmCacheAndTimeIt(
                Type.SEARCH,
                indexShard,
                commit,
                directory,
                warmingRatioProvider,
                endTargetsToWarm,
                false,
                searchRecoveryWarmingListener(plan, clusterStateSupplier, indexShard, directory, totalBytesToWarm, resumeRecoveryListener)
            );
        } else {
            warmCacheAndTimeIt(
                Type.SEARCH,
                indexShard,
                commit,
                directory,
                warmingRatioProvider,
                endTargetsToWarm,
                false,
                ActionListener.noop()
            );
            searchRecoveryWaitDurationMetric.record(
                0.0,
                Map.of(SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY, SearchRecoveryWaitOutcome.NO_WAIT.name())
            );
            resumeRecoveryListener.onResponse(null);
        }
    }

    // this indirection is for test purposes (some tests check the listener type that's passed in to warmCache)
    protected void warmCacheAndTimeIt(
        Type type,
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        WarmingRatioProvider warmingRatioProvider,
        @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
        boolean preWarmForIdLookup,
        ActionListener<Void> listener
    ) {
        warmCache(
            type,
            indexShard,
            commit,
            directory,
            warmingRatioProvider,
            endTargetsToWarm,
            preWarmForIdLookup,
            timeSearchRecoveryWarming(threadPool.relativeTimeInMillis(), listener)
        );
    }

    /**
     * Wraps {@code listener} (the one passed to {@link #warmCache}) so that {@link #searchRecoveryWarmDurationMetric} records how long
     * warming took, irrespective of whether recovery itself resumed earlier due to a timeout.
     */
    private ActionListener<Void> timeSearchRecoveryWarming(long startedMillis, ActionListener<Void> listener) {
        return ActionListener.runBefore(
            listener,
            () -> searchRecoveryWarmDurationMetric.record((threadPool.relativeTimeInMillis() - startedMillis) / 1000.0)
        );
    }

    protected void warmCache(
        Type type,
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        @Nullable WarmingRatioProvider warmingRatioProvider,
        @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
        boolean preWarmForIdLookup,
        ActionListener<Void> listener
    ) {
        assert type != Type.SEARCH || warmingRatioProvider != null : "warmingRatioProvider must not be null in search shard recovery path";
        ShardId shardId = indexShard.shardId();
        Store store = indexShard.store();
        if (store.isClosing() || store.tryIncRef() == false) {
            listener.onFailure(new AlreadyClosedException("Failed to warm cache [" + type + "] for " + shardId + ", store is closing"));
        } else {
            // The store ref is only needed to guard task enqueuing, not task execution: tasks check isCancelled() (= store.isClosing())
            // before touching the directory (optimistically) but the concrete directory can still serve reads from the object store after
            // being closed.
            // Releasing the ref immediately after enqueueing lets the shard close without waiting for queued tasks to drain.
            assert directory instanceof SearchDirectory || directory instanceof IndexBlobStoreCacheDirectory
                : "wrong directory " + directory + ", need directory that cannot fail when store is closed";
            try (var listeners = new RefCountingListener(listener)) {
                final boolean awaitPendingFills = type == Type.SEARCH;
                // special search shard prewarming based on timestamp range of CCs (more recent data is warmed more)
                final boolean isOfflineWarmingEnabled = searchOfflineWarmingEnabled;
                if (type == Type.SEARCH && (prefetchCommitsForSearchShardRecovery || isOfflineWarmingEnabled)) {
                    SubscribableListener.<Map<BccBlob, WarmTarget>>newForked(l1 -> {
                        if (endTargetsToWarm == null) {
                            Map<BccBlob, WarmTarget> targetsToWarm = ConcurrentCollections.newConcurrentMap();
                            ObjectStoreService.readReferencedCompoundCommitsUsingCache(
                                commit.commitFiles(),
                                // do not pass in any previously read BCC, because we actually want to ensure that the
                                // referenced CCs (headers) in this BCC are also populated in the cache
                                null,
                                directory,
                                BlobCacheIndexInput.WARMING,
                                // cannot run on the {@link PREWARM_THREAD_POOL} because this triggers AND waits for cache population,
                                // which itself runs on the {@link PREWARM_THREAD_POOL}, potentially triggering a deadlock
                                readCommitsForSearchWarmingExecutor,
                                referencedCompoundCommit -> {
                                    if (isOfflineWarmingEnabled) {
                                        long resolvedTs = directory.resolveRegionTimestampMillis(
                                            referencedCompoundCommit.statelessCompoundCommitReference()
                                                .compoundCommit()
                                                .getTimestampFieldValueRange()
                                        );
                                        var offset = byteRangeToWarmForCC(warmingRatioProvider, referencedCompoundCommit, resolvedTs).end();
                                        // blobSize is 0 as a sentinel until the bccBlobSizeConsumer fills it in;
                                        // We use unknown timestamps here: timestamps are only relevant when the cache boost preference
                                        // feature is enabled, which requires internal files replicated content for search shards.
                                        // This branch is only taken when replicated content is disabled.
                                        targetsToWarm.merge(
                                            referencedCompoundCommit.statelessCompoundCommitReference().bccBlob(),
                                            WarmTarget.withUnknownTimestamp(offset, 0L),
                                            WarmTarget::merge
                                        );
                                    }
                                },
                                (blobFile, bccSize) -> {
                                    if (isOfflineWarmingEnabled) {
                                        assert targetsToWarm.containsKey(blobFile);
                                        targetsToWarm.merge(blobFile, WarmTarget.withUnknownTimestamp(0L, bccSize), WarmTarget::merge);
                                    }
                                },
                                l1.map(aVoid -> {
                                    assert targetsToWarm.values().stream().allMatch(t -> t.blobSize() > 0);
                                    return targetsToWarm;
                                })
                            );
                        } else {
                            l1.onResponse(endTargetsToWarm);
                        }
                    }).<Void>andThen((l2, targetsToWarmFinal) -> {
                        if (isOfflineWarmingEnabled) {
                            warmBlobOffsets(indexShard, directory, targetsToWarmFinal, l2);
                        } else {
                            l2.onResponse(null);
                        }
                    }).addListener(listeners.acquire());
                }

                // regular shard recovery prewarming, which prefetches lucene files (headers & footers) required for shard recovery
                final var warmingRun = new WarmingRun(
                    type,
                    indexShard.shardId(),
                    "generation=" + commit.generation(),
                    Map.of(
                        "primary",
                        indexShard.routingEntry().primary(),
                        "es_primary_shard",
                        indexShard.routingEntry().primary(),
                        "prewarming_type",
                        type.name(),
                        "es_prewarming_type",
                        type.name(),
                        WARMING_TYPE_ATTRIBUTE_KEY,
                        "headerFooter"
                    )
                );
                boolean preWarmForIdLookupRequested = preWarmForIdLookup && (type == Type.INDEXING_EARLY || type == Type.INDEXING);
                if (preWarmForIdLookupRequested) {
                    idLookupPrewarmReqsTotalMetric.incrementBy(1, Map.of("es_blob_cache_prewarming_type", type.name()));
                }
                try (
                    // warming up the latest commit upon recovery/unhollowing will fetch a few regions of every active
                    // segment (the first region of every segment is always fetched)
                    var warmer = new ShardWarmer(
                        warmingRun,
                        indexShard,
                        store::isClosing,
                        commit.commitFiles(),
                        directory,
                        preWarmForIdLookupRequested && prewarmIndexShardForIdLookupsEnabled,
                        awaitPendingFills,
                        listeners.acquire()
                    )
                ) {
                    warmer.run();
                }
            } finally {
                store.decRef();
            }
        }
    }

    /**
     * A blob region to warm: the up-to (exclusive) offset in the blob to fetch, together with the representative data timestamp
     * to stamp the warmed regions with.
     */
    public record WarmTarget(long endOffset, long blobSize, long timestampMillis) {
        /**
         * A target with an unknown timestamp, for callers that only know how far to warm.
         */
        public static WarmTarget withUnknownTimestamp(long endOffset, long blobSize) {
            return new WarmTarget(endOffset, blobSize, SharedBlobCacheService.UNKNOWN_TIMESTAMP);
        }

        /**
         * Merges two warm targets for the same blob: takes the furthest end offset, the larger blob size
         * (0 is a sentinel for "not yet known"), and the most recent known timestamp.
         */
        public WarmTarget merge(WarmTarget other) {
            return new WarmTarget(
                Math.max(endOffset(), other.endOffset()),
                Math.max(blobSize(), other.blobSize()),
                BlobFileRanges.mostRecentKnownTimestamp(timestampMillis(), other.timestampMillis())
            );
        }
    }

    // Visible for testing
    protected static long totalBytesToWarm(@Nullable Map<BccBlob, WarmTarget> endTargetsToWarm) {
        return endTargetsToWarm == null ? 0L : endTargetsToWarm.values().stream().mapToLong(WarmTarget::endOffset).sum();
    }

    /**
     * Completes {@code resumeRecoveryListener} when warming finishes, or when the timeout budget is exhausted (whichever comes first).
     * Records {@link #searchRecoveryWaitDurationMetric} with {@link SearchRecoveryWaitOutcome#TIMEOUT} or
     * {@link SearchRecoveryWaitOutcome#WARMING_COMPLETE} depending on which of those two completed first. A warming failure that beats the
     * timeout also records the metric (attributed to {@link SearchRecoveryWaitOutcome#WARMING_COMPLETE}) and then fails
     * {@code resumeRecoveryListener}.
     *
     * <p>
     * {@code directory} and {@code bytesToWarm} only feed the timeout log line. The data set size comes from {@code directory}, not from
     * {@link IndexShard#storeStats}, because the latter calls {@code ensureOpen()} and fails the shard on {@link IOException}; neither is
     * acceptable while logging on a path where the store may already be closing.
     */
    public ActionListener<Void> searchRecoveryWarmingListener(
        SearchRecoveryTimeout initialPlan,
        Supplier<ClusterState> clusterStateSupplier,
        IndexShard indexShard,
        BlobStoreCacheDirectory directory,
        long bytesToWarm,
        ActionListener<Void> resumeRecoveryListener
    ) {
        assert initialPlan.awaitWarming();
        final long startedMillis = threadPool.relativeTimeInMillis();
        final long bytesWarmedAtStart = directory.totalBytesWarmedFromObjectStore();
        // The first of the two events to complete `recoveryWait` decides the recorded outcome. The second event is discarded. Events:
        // - timeout: the scheduled task (possibly re-evaluated) completes it with TIMEOUT
        // - warming completing (the listener returned to warmCache): completes it with WARMING_COMPLETE
        final SubscribableListener<SearchRecoveryWaitOutcome> recoveryWait = new SubscribableListener<>();

        // Registered before the caller enqueues any warming, and deregistered however the wait ends.
        shardsAwaitingRecoveryWarming.add(indexShard);
        recoveryWait.addListener(ActionListener.running(() -> shardsAwaitingRecoveryWarming.remove(indexShard)));

        final var timeoutTask = new ReevaluatingTimeoutTask(
            clusterStateSupplier,
            indexShard,
            bytesToWarm,
            () -> directory.totalBytesWarmedFromObjectStore() - bytesWarmedAtStart,
            startedMillis,
            recoveryWait
        );
        timeoutTask.scheduleNextTimeoutReevaluation(initialPlan);

        final ActionListener<Void> resumeRecoveryByForkingToGeneric = new ThreadedActionListener<>(
            threadPool.generic(),
            resumeRecoveryListener
        );

        final ActionListener<SearchRecoveryWaitOutcome> recordOutcomeThenForkResumeToGeneric = resumeRecoveryByForkingToGeneric.<
            SearchRecoveryWaitOutcome>map(outcome -> {
                assert outcome == SearchRecoveryWaitOutcome.TIMEOUT || outcome == SearchRecoveryWaitOutcome.WARMING_COMPLETE
                    : "expected TIMEOUT || WARMING_COMPLETE; was " + outcome;
                if (outcome == SearchRecoveryWaitOutcome.TIMEOUT) {
                    final long dataSetSizeInBytes = directory.estimateDataSetSizeInBytes();
                    final long bytesWarmed = directory.totalBytesWarmedFromObjectStore() - bytesWarmedAtStart;
                    final String contextDescription = timeoutTask.latestTimeoutContextDescription();
                    // Note that bytesWarmed covers every object store warm on this directory, including the header/footer regions that
                    // are not part of the offline warming targets counted by bytesToWarm, so the two are not a ratio.
                    final TimeValue totalWait = TimeValue.timeValueMillis(threadPool.relativeTimeInMillis() - startedMillis);
                    logger.warn(
                        new ESLogMessage(
                            "Search shard recovery cache warming timed out after [{}] ({}) for {}, "
                                + "shard data set size [{}], bytes to warm [{}], bytes warmed [{}]",
                            totalWait,
                            contextDescription,
                            indexShard.shardId(),
                            ByteSizeValue.ofBytes(dataSetSizeInBytes),
                            ByteSizeValue.ofBytes(bytesToWarm),
                            ByteSizeValue.ofBytes(bytesWarmed)
                        ).field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "shard", indexShard.shardId().toString())
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "warming_wait_millis", totalWait.millis())
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "warming_timeout_context", contextDescription)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "data_set_size_bytes", dataSetSizeInBytes)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "bytes_to_warm", bytesToWarm)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "bytes_warmed", bytesWarmed)
                    );
                }
                recordSearchRecoveryWaitDuration(startedMillis, outcome);
                return null;
            }).delegateResponse((delegate, e) -> {
                // Warming failed before the timeout fired. Record the wait metric anyway, attributed to WARMING_COMPLETE since the
                // warming side completed first, before propagating the failure to the resume listener.
                recordSearchRecoveryWaitDuration(startedMillis, SearchRecoveryWaitOutcome.WARMING_COMPLETE);
                delegate.onFailure(e);
            });

        // Best-effort inline cleanup on every completion path; the result is intentionally ignored. If the timeout won, the task has
        // already fired and cancel() is a no-op; if warming won or failed, the latest task is still pending and cancel() stops it.
        // The outcome is already decided by SubscribableListener regardless, so a redundant or too-late cancel is harmless.
        recoveryWait.addListener(ActionListener.runBefore(recordOutcomeThenForkResumeToGeneric, timeoutTask::cancel));

        // warming finishing wins with WARMING_COMPLETE; warming failures propagate (after recording the wait metric).
        return recoveryWait.map(ignored -> SearchRecoveryWaitOutcome.WARMING_COMPLETE);
    }

    private class ReevaluatingTimeoutTask implements Runnable {

        private final Supplier<ClusterState> clusterStateSupplier;
        private final IndexShard indexShard;
        private final long bytesToWarm;
        private final LongSupplier bytesWarmedSoFar;
        private final long startedMillis;
        private final SubscribableListener<SearchRecoveryWaitOutcome> recoveryWait;

        private volatile SearchRecoveryTimeout latestPlan;
        private volatile Scheduler.ScheduledCancellable scheduledTask;

        ReevaluatingTimeoutTask(
            Supplier<ClusterState> clusterStateSupplier,
            IndexShard indexShard,
            long bytesToWarm,
            LongSupplier bytesWarmedSoFar,
            long startedMillis,
            SubscribableListener<SearchRecoveryWaitOutcome> recoveryWait
        ) {
            this.clusterStateSupplier = clusterStateSupplier;
            this.indexShard = indexShard;
            this.bytesToWarm = bytesToWarm;
            this.bytesWarmedSoFar = bytesWarmedSoFar;
            this.startedMillis = startedMillis;
            this.recoveryWait = recoveryWait;
        }

        void scheduleNextTimeoutReevaluation(SearchRecoveryTimeout plan) {
            latestPlan = plan;
            scheduledTask = threadPool.schedule(this, plan.timeout(), threadPool.generic());
            // If recoveryWait completed meanwhile, the cancel() triggered by its completion missed this task. Checking only after
            // assigning scheduledTask guarantees that either this check or that cancel() sees it.
            if (recoveryWait.isDone()) {
                scheduledTask.cancel();
            }
        }

        @Override
        public void run() {
            // cancel() on the scheduled task is best-effort: if this command was already dequeued when cancel() ran, it
            // executes anyway. Skipping the work in that case avoids a pointless re-evaluation and a second completion of recoveryWait.
            if (recoveryWait.isDone()) {
                return;
            }
            try {
                final var elapsed = TimeValue.timeValueMillis(threadPool.relativeTimeInMillis() - startedMillis);
                final var extendedPlan = searchRecoveryTimeoutCalculationService.extendedTimeout(
                    clusterStateSupplier.get(),
                    indexShard,
                    bytesToWarm,
                    bytesWarmedSoFar.getAsLong(),
                    latestPlan,
                    elapsed
                );
                if (extendedPlan.awaitWarming()) {
                    logTimeoutExtension(latestPlan, extendedPlan, elapsed);
                    scheduleNextTimeoutReevaluation(extendedPlan);
                    return;
                }
            } catch (Exception e) {
                // offline warming should not fail the recovery, so ignore the exception
                logger.warn("Search shard recovery offline warming failed.", e);
            }
            recoveryWait.onResponse(SearchRecoveryWaitOutcome.TIMEOUT);
        }

        private void logTimeoutExtension(SearchRecoveryTimeout previousPlan, final SearchRecoveryTimeout plan, final TimeValue elapsed) {
            logger.info(
                "Search shard recovery cache warming timeout extended by [{}] ({} -> {}) for [{}]. Total timeout: [{}]",
                plan.timeout(),
                previousPlan.timeoutContext().description(),
                plan.timeoutContext().description(),
                indexShard.shardId(),
                TimeValue.timeValueMillis(elapsed.millis() + plan.timeout().millis())
            );
        }

        private String latestTimeoutContextDescription() {
            return latestPlan.timeoutContext().description();
        }

        void cancel() {
            scheduledTask.cancel();
        }
    }

    /// Records [#searchRecoveryWaitDurationMetric] for a wait that started at `startedMillis`, attributed to `outcome`.
    private void recordSearchRecoveryWaitDuration(long startedMillis, SearchRecoveryWaitOutcome outcome) {
        searchRecoveryWaitDurationMetric.record(
            (threadPool.relativeTimeInMillis() - startedMillis) / 1000.0,
            Map.of(SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY, outcome.name())
        );
    }

    public void warmCacheForBCCHeadersRead(
        IndexShard indexShard,
        BlobStoreCacheDirectory directory,
        Set<BccBlob> lastCommitBlobs,
        ActionListener<Void> listener
    ) {
        final Store store = indexShard.store();
        final ShardId shardId = indexShard.shardId();
        final Type warmingType = Type.INDEXING_BCC_HEADER_PREWARM;
        final var warmingRun = new WarmingRun(
            warmingType,
            shardId,
            "prewarm",
            Map.of(
                "primary",
                indexShard.routingEntry().primary(),
                "es_primary_shard",
                indexShard.routingEntry().primary(),
                "prewarming_type",
                warmingType.name(),
                "es_prewarming_type",
                warmingType.name(),
                WARMING_TYPE_ATTRIBUTE_KEY,
                "region0PreWarm"
            )
        );
        if (store.isClosing()) {
            listener.onFailure(
                new AlreadyClosedException("Failed to warm cache [" + warmingType + "] for " + shardId + ", store is closing")
            );
        } else {
            try (var warmer = new Region0Warmer(warmingRun, indexShard, store::isClosing, lastCommitBlobs, directory, listener)) {
                warmer.run();
            }
        }
    }

    public ByteRange byteRangeToWarmForCC(
        WarmingRatioProvider warmingRatioProvider,
        ObjectStoreService.StatelessCompoundCommitReferenceWithInternalFiles referencedCC,
        long resolvedCCTimestampMillis
    ) {
        final double warmingRatio = warmingRatioProvider.getWarmingRatio(
            referencedCC.statelessCompoundCommitReference().compoundCommit().getTimestampFieldValueRange(),
            resolvedCCTimestampMillis,
            threadPool.absoluteTimeInMillis()
        );
        assert warmingRatio >= 0.0;
        if (warmingRatio <= 0) {
            return ByteRange.EMPTY;
        } else {
            final long startPosition = referencedCC.statelessCompoundCommitReference().headerOffsetInTheBccBlobFile();
            final long sizeInBytes = referencedCC.statelessCompoundCommitReference().compoundCommit().sizeInBytes();
            final long warmEndExclusive = startPosition + Math.round(sizeInBytes * warmingRatio);
            final long commitEndExclusive = startPosition + sizeInBytes;
            return ByteRange.of(startPosition, Math.min(warmEndExclusive, commitEndExclusive));
        }
    }

    public WarmTarget computeWarmTarget(
        WarmingRatioProvider warmingRatioProvider,
        ObjectStoreService.StatelessCompoundCommitReferenceWithInternalFiles referencedCC,
        BlobStoreCacheDirectory directory
    ) {
        long ccTimestamp = directory.resolveRegionTimestampMillis(
            referencedCC.statelessCompoundCommitReference().compoundCommit().getTimestampFieldValueRange()
        );
        long endOffset = byteRangeToWarmForCC(warmingRatioProvider, referencedCC, ccTimestamp).end();
        return new WarmTarget(endOffset, 0L, ccTimestamp);
    }

    // protected for tests
    protected void warmBlobOffsets(
        IndexShard indexShard,
        BlobStoreCacheDirectory directory,
        Map<BccBlob, WarmTarget> targetsToWarmPerBlobFile,
        ActionListener<Void> listener
    ) {
        try (RefCountingListener listeners = new RefCountingListener(listener)) {
            for (var targetToWarm : targetsToWarmPerBlobFile.entrySet()) {
                // Warm from the start of the blob through the computed end. We used to skip the first cache region, assuming
                // readReferencedCompoundCommitsUsingCache had fully populated it; header-sized reads can leave gaps in that region,
                // so searches can miss until the full range is forced into cache (see RecoveryWarmer#shouldSkipLocationWarming for SEARCH).
                final WarmTarget target = targetToWarm.getValue();
                if (target.endOffset() > 0) {
                    warmBlobByteRange(
                        Type.SEARCH,
                        indexShard,
                        targetToWarm.getKey(),
                        ByteRange.of(0, target.endOffset()),
                        target.blobSize(),
                        target.timestampMillis(),
                        directory,
                        true,
                        listeners.acquire()
                    );
                }
            }
        }
    }

    private void warmBlobByteRange(
        Type type,
        IndexShard indexShard,
        BccBlob bccBlob,
        ByteRange byteRangeToWarm,
        long blobSize,
        long timestampMillis,
        BlobStoreCacheDirectory directory,
        boolean awaitPendingFills,
        ActionListener<Void> listener
    ) {
        final Store store = indexShard.store();
        final ShardId shardId = indexShard.shardId();
        final var warmingRun = new WarmingRun(
            type,
            shardId,
            "prewarm",
            Map.of("prewarming_type", type.name(), "es_prewarming_type", type.name(), WARMING_TYPE_ATTRIBUTE_KEY, "offline")
        );
        if (store.isClosing()) {
            listener.onFailure(new AlreadyClosedException("Failed to warm cache [" + type + "] for " + shardId + ", store is closing"));
        } else {
            try (
                var warmer = new BlobByteRangeWarmer(
                    warmingRun,
                    indexShard,
                    bccBlob,
                    byteRangeToWarm,
                    blobSize,
                    timestampMillis,
                    store::isClosing,
                    directory,
                    awaitPendingFills,
                    listener
                )
            ) {
                warmer.run();
            }
        }
    }

    private static final ThreadLocal<ByteBuffer> writeBuffer = ThreadLocal.withInitial(() -> {
        assert ThreadPool.assertCurrentThreadPool(
            StatelessThreadPools.PREWARM_THREAD_POOL,
            StatelessThreadPools.UPLOAD_PREWARM_THREAD_POOL,
            StatelessThreadPools.FILL_VIRTUAL_BATCHED_COMPOUND_COMMIT_CACHE_THREAD_POOL
        );
        return ByteBuffer.allocateDirect(MAX_BYTES_PER_WRITE);
    });

    private record WarmingRun(Type type, ShardId shardId, String logIdentifier, Map<String, Object> labels) {
        /**
         * Returns the subset of {@link #labels()} whose keys conform to the ES attribute naming convention
         * (i.e. keys prefixed with {@code es_}). Use this for metrics that carry no {@code SKIP_VALIDATION}
         * exemption in the APM metric validator, such as {@link #BLOB_CACHE_WARMING_DURATION_METRIC}.
         */
        Map<String, Object> conformingLabels() {
            return labels.entrySet()
                .stream()
                .filter(e -> e.getKey().startsWith("es_"))
                .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));
        }
    }

    protected void scheduleWarmingTask(AbstractWarmingTask warmTask) {
        warmingTaskRunner.enqueueTask(warmTask);
    }

    /// Whether warming for the shard should stop because a direct recovery cancellation has been requested while the recovery is
    /// waiting on that warming (see [#shardsAwaitingRecoveryWarming]).
    ///
    /// A direct recovery cancellation does not close the store, so without this the recovery cannot notice the cancellation until
    /// warming completes or times out. Only while the recovery is waiting on the warming though: afterwards it may no longer check for
    /// cancellation, and the shard can go on to start despite the request. Stopping early is only safe because
    /// `TransportStatelessUnpromotableRelocationAction#doExecute` calls `ensureRecoveryNotCancelled()` straight after the wait on
    /// warming, failing the recovery instead of letting the shard start with a partially warmed cache.
    private boolean isRecoveryCancelledWhileAwaitingWarming(IndexShard indexShard) {
        return indexShard.isRecoveryCancellationRequested() && shardsAwaitingRecoveryWarming.contains(indexShard);
    }

    private class ShardWarmer extends AbstractWarmer {

        private final ConcurrentMap<BlobRegion, BlobRangesQueue> queues = new ConcurrentHashMap<>();
        private final IndexShard indexShard;
        private final Map<String, BlobLocation> filesToWarm;
        private final int segmentCount;
        protected final AtomicLong skippedTasksCount = new AtomicLong(0L);
        private final boolean preWarmForIdLookup;

        ShardWarmer(
            WarmingRun warmingRun,
            IndexShard indexShard,
            Supplier<Boolean> isStoreClosing,
            Map<String, BlobLocation> filesToWarm,
            BlobStoreCacheDirectory directory,
            boolean preWarmForIdLookup,
            boolean awaitPendingFills,
            ActionListener<Void> listener
        ) {
            super(warmingRun, isStoreClosing, directory, awaitPendingFills, listener);
            this.indexShard = indexShard;
            this.filesToWarm = Collections.unmodifiableMap(filesToWarm);
            this.segmentCount = segmentCount(filesToWarm);
            this.preWarmForIdLookup = preWarmForIdLookup;
        }

        void run() {
            filesToWarm.entrySet()
                .stream()
                .sorted(Map.Entry.comparingByKey(new IndexingShardWarmingComparator()))
                .forEach(entry -> addFile(entry.getKey(), LuceneFilesExtensions.fromFile(entry.getKey()), entry.getValue()));
        }

        @Override
        protected boolean isCancelled() {
            return super.isCancelled()
                || (indexShard.state() != IndexShardState.RECOVERING
                    && warmingRun.type != Type.UNHOLLOWING
                    && warmingRun.type != Type.HOLLOWING)
                // for search recovery this warming is part of what the recovery waits on, together with the offline warming
                || isRecoveryCancelledWhileAwaitingWarming(indexShard);
        }

        @Override
        protected void onWarmingSuccess(long duration) {
            logger.log(
                duration >= 5000 ? Level.INFO : Level.DEBUG,
                "header/footer warming {} {} warming completed in {} ms ({} segments, {} files, {} tasks, {} skipped tasks, {} bytes)",
                warmingRun.shardId(),
                warmingRun.type(),
                duration,
                segmentCount,
                filesToWarm.size(),
                tasksCount.get(),
                skippedTasksCount.get(),
                totalBytesCopied.get()
            );
        }

        private static int segmentCount(Map<String, BlobLocation> filesToWarm) {
            return Math.toIntExact(
                filesToWarm.keySet().stream().filter(file -> LuceneFilesExtensions.fromFile(file) == LuceneFilesExtensions.SI).count()
            );
        }

        /**
         * Finds and scheduled the regions of the compound commit blob that must be warmed up for the given file.
         * <p>
         * The regions to warm are:
         * - the region containing the file header (but the size of the header is unknown so 1024 bytes will be requested)
         * - the region containing the file footer (usually 16 bytes)
         * If the file is a Lucene metadata file or is less than 1024 bytes then it is fully requested to compute the region(s).
         * Additionally this detects and warms the CFE entries
         * </p>
         * @param fileName      the name of the Lucene physical file (ie, for files embedded in .cfs segment this is the .cfs file name)
         * @param fileExtension the extension of the Lucene file (ie, for files embedded in .cfs segment this is the entry's file extension)
         * @param blobLocation  the blob location of the Lucene file
         */
        private void addFile(String fileName, @Nullable LuceneFilesExtensions fileExtension, BlobLocation blobLocation) {
            if (isCancelled()) {
                // stop warming
            } else if (fileExtension == LuceneFilesExtensions.CFE) {
                SubscribableListener
                    // warm entire CFE file
                    .<Void>newForked(listener -> addLocation(blobLocation, fileName, listener))
                    // parse it and schedule warming of corresponding parts of CFS file
                    .andThenAccept(ignored -> addCfe(fileName))
                    .addListener(listeners.acquire());
            } else if (shouldFullyWarmUp(fileName, fileExtension, preWarmForIdLookup) || blobLocation.fileLength() <= BUFFER_SIZE) {
                // warm entire file when it is small or required for id lookup
                addLocation(blobLocation, fileName, listeners.acquire());
            } else {
                // header
                addLocation(blobLocation, fileName, blobLocation.offset(), BUFFER_SIZE, listeners.acquire());
                // footer
                addLocation(
                    blobLocation,
                    fileName,
                    blobLocation.offset() + blobLocation.fileLength() - CodecUtil.footerLength(),
                    CodecUtil.footerLength(),
                    listeners.acquire()
                );
            }
        }

        private void addLocation(BlobLocation location, String fileName, ActionListener<Void> listener) {
            addLocation(location, fileName, location.offset(), location.fileLength(), listener);
        }

        private void addLocation(BlobLocation location, String fileName, long position, long length, ActionListener<Void> listener) {
            final long start = length <= Integer.MAX_VALUE ? directory.getPosition(fileName, position, (int) length) : position;
            final long end = start + length;
            final int regionSize = cacheService.getRegionSize();
            final int startRegion = cacheService.getRegion(start);
            final int endRegion = cacheService.getEndingRegion(end);
            // There is a race here with searchDirectory which could have been updated midway through warming. This could result in
            // no timestamp for a previously known file.
            final long timestampMillis = directory.resolveRegionTimestampMillis(directory.getTimestampMillis(fileName));

            if (startRegion == endRegion) {
                BlobRegion blobRegion = new BlobRegion(location.bccBlob(), startRegion);
                enqueueLocation(blobRegion, location, start, length, timestampMillis, listener);
            } else {
                try (var listeners = new RefCountingListener(listener)) {
                    for (int r = startRegion; r <= endRegion; r++) {
                        // adjust the position & length to the region
                        var range = ByteRange.of(Math.max(start, (long) r * regionSize), Math.min(end, (r + 1L) * regionSize));
                        BlobRegion blobRegion = new BlobRegion(location.bccBlob(), r);
                        enqueueLocation(blobRegion, location, range.start(), range.length(), timestampMillis, listeners.acquire());
                    }
                }
            }
        }

        private void addCfe(String fileName) {
            assert LuceneFilesExtensions.fromFile(fileName) == LuceneFilesExtensions.CFE : fileName;
            // We spawn to the generic pool here (via a throttled task runner), so that we have the following invocation path across
            // the thread pools: GENERIC (recovery/hollowing/unhollowing) -> FILL_VBCC_THREAD_POOL (if fetching from indexing node)
            // -> GENERIC.
            // We expect no blocking here since `addCfe` gets called AFTER warming the region.
            cfeThrottledTaskRunner.enqueueTask(listeners.acquire().map(ref -> {
                try (ref) {
                    if (isCancelled()) {
                        return null;
                    }
                    assert directory instanceof SearchDirectory || directory instanceof IndexBlobStoreCacheDirectory
                        : "wrong directory " + directory + ", need directory that cannot fail in open input";
                    try (var in = directory.openInput(fileName, IOContext.READONCE)) {
                        var entries = Lucene90CompoundEntriesReader.readEntries(in);

                        if (logger.isDebugEnabled()) {
                            logger.debug("Detected {} entries in {}: {}", entries.size(), fileName, entries);
                        }

                        var cfs = fileName.replace(".cfe", ".cfs");
                        var cfsLocation = filesToWarm.get(cfs);
                        assert cfsLocation != null : cfs;

                        entries.entrySet()
                            .stream()
                            .sorted(Map.Entry.comparingByKey(new IndexingShardWarmingComparator()))
                            .forEach(
                                entry -> addFile(
                                    cfs,
                                    LuceneFilesExtensions.fromFile(entry.getKey()),
                                    new BlobLocation(
                                        cfsLocation.bccBlob(),
                                        cfsLocation.offset() + entry.getValue().offset(),
                                        entry.getValue().length()
                                    )
                                )
                            );
                        return null;
                    }
                }
            }));
        }

        private boolean shouldSkipLocationWarming(long position) {
            if (warmingRun.type.skipsWarmingForRegion0Locations == false) {
                return false;
            }
            // region 0 is already loaded by this point while resolving full set of commit files and safe to skip.
            // See org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService#readIndexingShardState
            // reads that span regions will be split into separate tasks, so checking the starting position suffices.
            return position / cacheService.getRegionSize() == 0;
        }

        // When using replicated ranges, the location should already be translated to its replicated counterpart
        private void enqueueLocation(
            BlobRegion blobRegion,
            BlobLocation blobLocation,
            long position,
            long length,
            long timestampMillis,
            ActionListener<Void> listener
        ) {
            if (shouldSkipLocationWarming(position)) {
                skippedTasksCount.incrementAndGet();
                listener.onResponse(null);
                return;
            }

            var blobRanges = queues.computeIfAbsent(blobRegion, BlobRangesQueue::new);
            if (blobRanges.add(blobLocation, position, length, timestampMillis, listener)) {
                scheduleWarmingTask(new WarmingTask(warmingRun.type, blobRanges));
            }
        }

        private static boolean shouldFullyWarmUp(
            String fileName,
            @Nullable LuceneFilesExtensions fileExtension,
            boolean preWarmForIdLookup
        ) {
            return fileExtension == null // segments_N are fully warmed up in cache
                || fileExtension.isMetadata() // metadata files
                || StatelessCompoundCommit.isGenerationalFile(fileName) // generational files
                || (preWarmForIdLookup && fileExtension == LuceneFilesExtensions.TIP) // term index for id lookup
                || (preWarmForIdLookup && fileExtension == LuceneFilesExtensions.BFI); // bloom filter index for id lookup
        }
    }

    private class MergeWarmer extends AbstractWarmer {

        private final Collection<BlobLocation> locationsToWarm;
        private final BooleanSupplier mergeCancelled;
        private final int segmentCount;

        MergeWarmer(
            WarmingRun warmingRun,
            Supplier<Boolean> isStoreClosing,
            Map<String, BlobLocation> filesToWarm,
            int segmentCount,
            BooleanSupplier mergeCancelled,
            BlobStoreCacheDirectory directory,
            ActionListener<Void> listener
        ) {
            super(warmingRun, isStoreClosing, directory, false, listener);
            this.locationsToWarm = filesToWarm.values();
            this.mergeCancelled = mergeCancelled;
            this.segmentCount = segmentCount;
        }

        void run() {
            HashMap<BccBlob, Long> locations = new HashMap<>();
            for (BlobLocation location : locationsToWarm) {
                // compute the largest position in the blob that needs to be warmed
                locations.compute(location.bccBlob(), (blobFile, existingLength) -> {
                    long embeddedEndOffset = location.offset() + location.fileLength();
                    if (existingLength == null) {
                        return embeddedEndOffset;
                    } else {
                        return Math.max(embeddedEndOffset, existingLength);
                    }
                });

            }

            locations.forEach((blobFile, length) -> {
                int endingRegion = cacheService.getEndingRegion(length);
                for (int i = 0; i <= endingRegion; i++) {
                    scheduleWarmingTask(new WarmBlobRegionTask(warmingRun.type, blobFile, i, listeners.acquire()));
                }
            });
        }

        @Override
        protected boolean isCancelled() {
            return super.isCancelled() || mergeCancelled.getAsBoolean();
        }

        @Override
        protected void onWarmingSuccess(long duration) {
            logger.log(
                duration >= 5000 ? Level.INFO : Level.DEBUG,
                "merge warming {} {} warming completed in {} ms ({} segments, {} files, {} tasks, {} bytes)",
                warmingRun.shardId(),
                warmingRun.type(),
                duration,
                segmentCount,
                locationsToWarm.size(),
                tasksCount.get(),
                totalBytesCopied.get()
            );
        }
    }

    /// The warming of a blob in the BCC blob metrics, counted once whether the blob is warmed by one task or by a task per cache region:
    /// it is enqueued from its creation, running from when its first task starts, and done when its warming is [#finished].
    private final class BlobWarmingMetrics {
        private final Map<String, Object> attributes;
        private final AtomicBoolean started = new AtomicBoolean();

        BlobWarmingMetrics(long blobSize) {
            this.attributes = Map.of(BCC_SIZE_ATTRIBUTE_KEY, bccSizeBucket(blobSize));
            enqueuedBccBlobsMetric.add(1, attributes);
        }

        /// A task of the blob starts. Only the first one counts.
        void started() {
            if (started.compareAndSet(false, true)) {
                runningBccBlobsMetric.add(1, attributes);
                enqueuedBccBlobsMetric.add(-1, attributes);
            }
        }

        /// The tasks of the blob are done, warmed, cancelled or failed. A blob that failed before any of its tasks started is not done.
        void finished() {
            if (started.get()) {
                runningBccBlobsMetric.add(-1, attributes);
                doneBccBlobsMetric.incrementBy(1, attributes);
            } else {
                enqueuedBccBlobsMetric.add(-1, attributes);
            }
        }
    }

    /**
     * Warms an arbitrary byte range from the blob file.
     * The caller must ensure that the {@link ByteRange} is inside the limits of the blob file.
     */
    private class BlobByteRangeWarmer extends SharedBlobCacheWarmingService.AbstractWarmer {
        private final IndexShard indexShard;
        private final BccBlob bccBlob;
        private final ByteRange byteRangeToWarm;
        private final long blobSize;
        private final long timestampMillis;

        BlobByteRangeWarmer(
            SharedBlobCacheWarmingService.WarmingRun warmingRun,
            IndexShard indexShard,
            BccBlob bccBlob,
            ByteRange byteRangeToWarm,
            long blobSize,
            long timestampMillis,
            Supplier<Boolean> isStoreClosing,
            BlobStoreCacheDirectory directory,
            boolean awaitPendingFills,
            ActionListener<Void> listener
        ) {
            super(warmingRun, isStoreClosing, directory, awaitPendingFills, listener);
            this.indexShard = indexShard;
            this.bccBlob = bccBlob;
            this.byteRangeToWarm = byteRangeToWarm;
            this.blobSize = blobSize;
            this.timestampMillis = timestampMillis;
        }

        void run() {
            if (orderTasksByBlobOffset() == false) {
                final var metrics = new BlobWarmingMetrics(blobSize);
                scheduleWarmingTask(
                    new WarmBlobByteRangeTask(
                        warmingRun.type,
                        bccBlob,
                        byteRangeToWarm,
                        metrics,
                        false,
                        timestampMillis,
                        ActionListener.runBefore(listeners.acquire(), metrics::finished)
                    )
                );
            } else {
                // A task holds its slot in the warmingTaskRunner until all of its range is warmed, and a task of the whole range is ordered
                // by its start, which is always 0. So the range is split by cache region: each task is ordered by its own offset
                // in the blob, and gives its slot back after one region, so that the tasks at the start of a blob of another warming can
                // go first.
                new RegionWarmingTasks(warmByteRangePerFileConcurrency).start();
            }
        }

        /// Warms the range of the blob with one task per cache region, creating a task when the previous one is done instead of all of
        /// them upfront, so that the memory used and the tasks queued for a blob do not grow with its size. As in the unsplit warming, at
        /// most [#WARM_BYTE_RANGE_PER_FILE_CONCURRENCY_SETTING] regions of the blob are warmed at a time. The warming of the blob stops at
        /// the first task that fails or when it is cancelled, and completes after the tasks that were already created.
        private final class RegionWarmingTasks {
            private final int concurrency;
            private final long regionSize = cacheService.getRegionSize();
            private final ActionListener<Void> blobWarmed = listeners.acquire();
            private final BlobWarmingMetrics metrics = new BlobWarmingMetrics(blobSize);
            private final AtomicLong nextStart = new AtomicLong(byteRangeToWarm.start());
            private final AtomicInteger tasksInFlight = new AtomicInteger();
            private final AtomicReference<Exception> failure = new AtomicReference<>();

            RegionWarmingTasks(int concurrency) {
                this.concurrency = concurrency;
            }

            void start() {
                // the tasks are counted before they are scheduled, so that the warming does not complete while others are created
                tasksInFlight.incrementAndGet();
                try {
                    for (int i = 0; i < concurrency; i++) {
                        scheduleNextTask();
                    }
                } finally {
                    taskDone();
                }
            }

            /// Schedules the task of the next region, if there is one and no task has failed: the warming of the blob does not wait for
            /// more tasks than the ones that are already scheduled once it has failed. The tasks of the blob can be done, and so call
            /// this, concurrently, so the region is claimed atomically. A task that cannot be scheduled fails the warming of the blob as a
            /// task that fails does, otherwise the warming of the blob would never complete.
            private void scheduleNextTask() {
                if (failure.get() != null) {
                    return;
                }
                final long rangeEnd = byteRangeToWarm.end();
                final long start = nextStart.getAndUpdate(next -> next >= rangeEnd ? next : endOfTaskStartingAt(next));
                if (start >= rangeEnd) {
                    return;
                }
                tasksInFlight.incrementAndGet();
                final var taskListener = new ActionListener<Void>() {
                    @Override
                    public void onResponse(Void ignored) {
                        try {
                            if (isCancelled() == false) {
                                scheduleNextTask();
                            }
                        } finally {
                            taskDone();
                        }
                    }

                    @Override
                    public void onFailure(Exception e) {
                        failure.compareAndSet(null, e);
                        taskDone();
                    }
                };
                try {
                    scheduleWarmingTask(
                        new WarmBlobByteRangeTask(
                            warmingRun.type,
                            bccBlob,
                            ByteRange.of(start, endOfTaskStartingAt(start)),
                            metrics,
                            true,
                            timestampMillis,
                            taskListener
                        )
                    );
                } catch (Exception e) {
                    taskListener.onFailure(e);
                }
            }

            /// The end of the task that starts at {@code start}: the end of its cache region, or of the range to warm if that is first.
            private long endOfTaskStartingAt(long start) {
                return Math.min(byteRangeToWarm.end(), (start / regionSize + 1) * regionSize);
            }

            private void taskDone() {
                if (tasksInFlight.decrementAndGet() == 0) {
                    metrics.finished();
                    final var e = failure.get();
                    if (e == null) {
                        blobWarmed.onResponse(null);
                    } else {
                        blobWarmed.onFailure(e);
                    }
                }
            }
        }

        @Override
        protected boolean isCancelled() {
            return super.isCancelled() || isRecoveryCancelledWhileAwaitingWarming(indexShard);
        }

        @Override
        protected void onWarmingSuccess(long duration) {
            assert byteRangeToWarm.start() == 0L
                : "byte range warmer NOT used with prefix ranges, is the warming ratio metric still correct?";
            warmingRatioMetric.record(
                (double) byteRangeToWarm.length() / blobSize,
                Map.of(BCC_SIZE_ATTRIBUTE_KEY, bccSizeBucket(blobSize))
            );
            warmingRequestedBytesTotalMetric.incrementBy(byteRangeToWarm.length(), Map.of(BCC_SIZE_ATTRIBUTE_KEY, bccSizeBucket(blobSize)));
            logger.log(
                duration >= 5000 ? Level.INFO : Level.DEBUG,
                "offline warming {} {} warming {} completed in {} ms ({}, {} tasks, {} bytes copied to cache)",
                warmingRun.shardId(),
                warmingRun.type(),
                bccBlob.termAndGeneration(),
                duration,
                byteRangeToWarm,
                tasksCount.get(),
                totalBytesCopied.get()
            );
        }
    }

    /**
     * Warms only region 0 (the first {@code regionSize} bytes) of each blob file referenced by a compound commit.
     * This is used before BCC header reads during indexing shard recovery to avoid cache misses in the read chain.
     */
    private class Region0Warmer extends AbstractWarmer {
        private final IndexShard indexShard;
        private final Set<BccBlob> bccBlobs;

        Region0Warmer(
            WarmingRun warmingRun,
            IndexShard indexShard,
            Supplier<Boolean> isStoreClosing,
            Set<BccBlob> bccBlobs,
            BlobStoreCacheDirectory directory,
            ActionListener<Void> listener
        ) {
            super(warmingRun, isStoreClosing, directory, false, listener);
            this.indexShard = indexShard;
            this.bccBlobs = bccBlobs;
        }

        void run() {
            for (var blobFile : bccBlobs) {
                scheduleWarmingTask(new WarmBlobRegionTask(warmingRun.type, blobFile, 0, listeners.acquire()));
            }
        }

        @Override
        protected boolean isCancelled() {
            // a region-0 is only prewarmed to speed up BCC-header reads of an ongoing recovery
            return super.isCancelled() || indexShard.state() != IndexShardState.RECOVERING;
        }

        @Override
        protected void onWarmingSuccess(long duration) {
            logger.log(
                duration >= 5000 ? Level.INFO : Level.DEBUG,
                "{} {} pre-warming region 0 of {} blobs completed in {} ms ({} bytes copied to cache)",
                warmingRun.shardId(),
                warmingRun.type(),
                bccBlobs.size(),
                duration,
                totalBytesCopied.get()
            );
        }
    }

    // protected for tests
    protected abstract class AbstractWarmer implements Releasable {

        protected final WarmingRun warmingRun;
        protected final BlobStoreCacheDirectory directory;
        protected final Supplier<Boolean> isStoreClosing;
        protected final RefCountingListener listeners;
        protected final AtomicLong tasksCount = new AtomicLong(0L);
        protected final AtomicLong totalBytesCopied = new AtomicLong(0L);
        /// Whether a warming task must wait for a range that another caller is already filling.
        protected final boolean awaitPendingFills;

        AbstractWarmer(
            WarmingRun warmingRun,
            Supplier<Boolean> isStoreClosing,
            BlobStoreCacheDirectory directory,
            boolean awaitPendingFills,
            ActionListener<Void> listener
        ) {
            this.warmingRun = warmingRun;
            this.awaitPendingFills = awaitPendingFills;
            this.isStoreClosing = isStoreClosing;
            this.directory = directory;
            this.listeners = new RefCountingListener(metering(logging(listener)));
        }

        /// Whether the tasks of this warming are ordered by their offset in their blob, see
        /// [#ORDER_WARMING_TASKS_BY_BLOB_OFFSET_SETTING]. Only the warming of a search shard recovery is.
        protected boolean orderTasksByBlobOffset() {
            return warmingRun.type == Type.SEARCH && orderWarmingTasksByBlobOffsetEnabled;
        }

        private ActionListener<Void> logging(ActionListener<Void> target) {
            final long started = threadPool.relativeTimeInMillis();
            logger.debug("{} {} warming, {}", warmingRun.shardId(), warmingRun.type(), warmingRun.logIdentifier());
            return ActionListener.runBefore(target, () -> {
                final long duration = threadPool.relativeTimeInMillis() - started;
                warmingDurationMetric.record(duration / 1000.0, warmingRun.conformingLabels());
                onWarmingSuccess(duration);
            }).delegateResponse((l, e) -> {
                onWarmingFailed(e);
                l.onFailure(e);
            });
        }

        private ActionListener<Void> metering(ActionListener<Void> target) {
            // Use runBefore so the metric is recorded before the outer listener is notified, ensuring that callers waiting on that
            // listener will observe the complete metric count. The runnable never throws: any unexpected exception from incrementBy is
            // caught and logged so it cannot divert the outer listener to onFailure.
            return ActionListener.runBefore(target, () -> {
                try {
                    cacheWarmingPageAlignedBytesTotalMetric.incrementBy(totalBytesCopied.get(), warmingRun.labels());
                } catch (Throwable t) {
                    logger.warn(
                        () -> Strings.format(
                            "Failed to record page-aligned bytes metric for %s %s",
                            warmingRun.shardId(),
                            warmingRun.type()
                        ),
                        t
                    );
                }
            });
        }

        @Override
        public void close() {
            listeners.close();
        }

        protected abstract void onWarmingSuccess(long duration);

        protected void onWarmingFailed(Exception e) {
            org.apache.logging.log4j.util.Supplier<String> logMessage = () -> Strings.format(
                "%s %s warming failed with message %s",
                warmingRun.shardId(),
                warmingRun.type(),
                e.getMessage()
            );
            if (logger.isDebugEnabled()) {
                logger.debug(logMessage, e);
            } else {
                logger.info(logMessage);
            }
        }

        protected void scheduleWarmingTask(AbstractWarmingTask warmTask) {
            SharedBlobCacheWarmingService.this.scheduleWarmingTask(warmTask);
            tasksCount.incrementAndGet();
        }

        /// Warms a single blob region. Holds the [#warmingTaskRunner] slot until the [SharedBlobCacheService#maybeFetchRegion] completes
        /// and so the number of the in flight to-read regions is bounded by the limit of [#warmingTaskRunner].
        protected class WarmBlobRegionTask extends AbstractWarmingTask {
            private final BccBlob bccBlob;
            private final int region;
            private final ActionListener<Void> listener;

            WarmBlobRegionTask(Type type, BccBlob bccBlob, int region, ActionListener<Void> listener) {
                super(type, warmingTaskNumber.getAndIncrement());
                assert region >= 0 : region;
                this.bccBlob = Objects.requireNonNull(bccBlob);
                this.region = region;
                this.listener = listener;

                logger.trace("{} {}: scheduled {} region {}", warmingRun.shardId(), warmingRun.type(), bccBlob, region);
            }

            @Override
            public void onResponse(Releasable releasable) {
                // Indexing-only warmer. Thus, can pass UNKNOWN cache-region timestamps in maybeFetchRegion later as timestamps are only
                // used by search shards.
                assert warmingRun.type == Type.INDEXING_MERGE || warmingRun.type == Type.INDEXING_BCC_HEADER_PREWARM : warmingRun.type;

                var releasedListener = ActionListener.releaseAfter(listener, releasable);
                if (isCancelled()) {
                    releasedListener.onResponse(null);
                    return;
                }

                var cacheKey = new FileCacheKey(warmingRun.shardId(), bccBlob.primaryTerm(), bccBlob.blobName());
                long offset = (long) region * cacheService.getRegionSize();

                cacheService.maybeFetchRegion(
                    cacheKey,
                    region,
                    cacheService.getRegionSize(),
                    new LazyRangeMissingHandler<>(
                        () -> new SequentialRangeMissingHandler(
                            WarmBlobRegionTask.this,
                            cacheKey.fileName(),
                            ByteRange.of(offset, offset + cacheService.getRegionSize()),
                            directory.getCacheBlobReaderForWarming(bccBlob),
                            () -> writeBuffer.get().clear(),
                            totalBytesCopied::addAndGet,
                            StatelessThreadPools.PREWARM_THREAD_POOL
                        )
                    ),
                    fetchExecutor,
                    SharedBlobCacheService.UNKNOWN_TIMESTAMP,
                    releasedListener.map(b -> null)
                );
            }

            @Override
            public void onFailure(Exception e) {
                logger.error(
                    () -> format("%s %s failed to warm blob %s region %d", warmingRun.shardId(), warmingRun.type(), bccBlob, region),
                    e
                );
                listener.onFailure(e);
            }

            @Override
            public String toString() {
                return "WarmBlobRegionTask{blobFile=" + bccBlob + ", region=" + region + "}";
            }
        }

        /**
         * Warms in cache all pending file locations of a given blob region.
         */
        protected class WarmingTask extends AbstractWarmingTask {

            private final BlobRangesQueue queue;
            private final BlobRegion blobRegion;
            // pinned when the task is created: the key of a task in the queue must not change
            private final boolean orderWarmingTasksByBlobOffset = orderTasksByBlobOffset();

            WarmingTask(Type type, BlobRangesQueue queue) {
                super(type, warmingTaskNumber.getAndIncrement());
                this.queue = Objects.requireNonNull(queue);
                this.blobRegion = queue.blobRegion;
                logger.trace("{} {}: scheduled {}", warmingRun.shardId(), warmingRun.type(), blobRegion);
            }

            @Override
            long orderingBlobOffset() {
                return orderWarmingTasksByBlobOffset ? (long) blobRegion.region * cacheService.getRegionSize() : 0L;
            }

            @Override
            public void onResponse(Releasable releasable) {
                try (RefCountingRunnable refs = new RefCountingRunnable(() -> Releasables.close(releasable))) {
                    var cacheKey = new FileCacheKey(warmingRun.shardId(), blobRegion.blob.primaryTerm(), blobRegion.blob.blobName());

                    var remaining = queue.counter.get();
                    assert 0 < remaining : remaining;

                    while (0 < remaining) {
                        for (int i = 0; i < remaining; i++) {
                            var item = queue.queue.poll();
                            assert item != null;

                            if (isCancelled()) {
                                item.listener().onResponse(null);
                                continue;
                            }

                            var blobLocation = item.blobLocation();
                            var cacheBlobReader = directory.getCacheBlobReaderForWarming(blobLocation.bccBlob());
                            var itemListener = ActionListener.releaseAfter(item.listener(), Releasables.assertOnce(refs.acquire()));
                            maybeFetchBlobRange(item, cacheBlobReader, cacheKey, itemListener.delegateResponse((l, e) -> {
                                if (ExceptionsHelper.unwrap(e, ResourceAlreadyUploadedException.class) != null) {
                                    logger.debug(() -> "retrying " + blobLocation + " from object store", e);
                                    // retrying runs on {@link StatelessPlugin#FILL_VIRTUAL_BATCHED_COMPOUND_COMMIT_CACHE_THREAD_POOL}
                                    // threads, but that is OK because fetchRange never blocks the calling thread. For search warming it
                                    // may wait for another caller's fill, but only by completing the listener later: no thread is held.
                                    maybeFetchBlobRange(item, cacheBlobReader, cacheKey, l);
                                } else {
                                    l.onFailure(e);
                                }
                            }));
                        }

                        remaining = queue.counter.addAndGet(-remaining);
                        assert 0 <= remaining : remaining;
                    }
                }
            }

            private void maybeFetchBlobRange(
                BlobRange item,
                CacheBlobReader cacheBlobReader,
                FileCacheKey cacheKey,
                ActionListener<Void> listener
            ) {
                ActionListener.run(listener, (l) -> {
                    // compute the range to warm in cache
                    var range = maybeMinimizeRange(
                        cacheBlobReader.getRange(
                            item.position(),
                            Math.toIntExact(item.length()),
                            queue.maxBlobLength.get() - item.position()
                        ),
                        item
                    );

                    cacheService.maybeFetchRange(
                        cacheKey,
                        blobRegion.region,
                        range,
                        // this length is not used since we overload computeCacheFileRegionSize in StatelessSharedBlobCacheService
                        // to fully utilize each region. So we just pass it with a value that cover the current region.
                        (long) (blobRegion.region + 1) * cacheService.getRegionSize(),
                        // Can be executed on different thread pool depending whether we read from
                        // the SharedBlobCacheWarmingService (PREWARM_THREAD_POOL pool) or the IndexingShardCacheBlobReader (VBCC pool)
                        new SequentialRangeMissingHandler(
                            WarmingTask.this,
                            cacheKey.fileName(),
                            range,
                            cacheBlobReader,
                            () -> writeBuffer.get().clear(),
                            totalBytesCopied::addAndGet,
                            StatelessThreadPools.PREWARM_THREAD_POOL,
                            StatelessThreadPools.FILL_VIRTUAL_BATCHED_COMPOUND_COMMIT_CACHE_THREAD_POOL
                        ),
                        fetchExecutor,
                        item.timestampMillis(),
                        awaitPendingFills,
                        l.map(ignored -> null)
                    );
                });
            }

            private ByteRange maybeMinimizeRange(ByteRange range, BlobRange item) {
                // Step is equal to range size, effectively disable the step-sized prewarming
                if (prewarmingRangeMinimizationStep == cacheService.getRangeSize()) {
                    return range;
                }
                // This is a hack to minimize the amount of data we pre-warm
                if (range.length() != cacheService.getRangeSize()) {
                    // only change cache ranges when reading from the blob store
                    return range;
                }
                if (blobRegion.region == 0) {
                    // keep existing range as region 0 contains mostly metadata
                    return range;
                }
                // The rounding depends on the rangeSize to be integer multiples of the stepSize which is guaranteed in setting validation
                final long minimizedEnd = BlobCacheUtils.roundUpToAlignedSize(item.position + item.length, prewarmingRangeMinimizationStep);
                if (minimizedEnd < range.end()) {
                    assert assertCorrectMinimizedEnd(range, item, minimizedEnd);
                    return ByteRange.of(range.start(), minimizedEnd);
                } else {
                    return range;
                }
            }

            private boolean assertCorrectMinimizedEnd(ByteRange range, BlobRange item, long minimizedEnd) {
                assert minimizedEnd < range.end() : minimizedEnd + " >= " + range.end();
                assert minimizedEnd >= range.start() : minimizedEnd + "<" + range.start();
                assert minimizedEnd >= item.position + item.length : minimizedEnd + "<" + item.position + item.length;
                assert (minimizedEnd - range.start()) % prewarmingRangeMinimizationStep == 0
                    : minimizedEnd + "-" + range.start() + " vs " + prewarmingRangeMinimizationStep;
                return true;
            }

            @Override
            public void onFailure(Exception e) {
                logger.error(() -> format("%s %s failed to warm region %s", warmingRun.shardId(), warmingRun.type(), blobRegion), e);
            }

            @Override
            public String toString() {
                return "WarmingTask{region=" + blobRegion + "}";
            }
        }

        // protected for tests
        protected class WarmBlobByteRangeTask extends AbstractWarmingTask {
            // protected for tests
            protected final BccBlob bccBlob;
            // protected for tests
            protected final ByteRange byteRangeToWarm;
            private final long timestampMillis;
            private final ActionListener<Void> listener;
            private final BlobWarmingMetrics metrics;
            private final boolean orderWarmingTasksByBlobOffset;

            /// @param metrics the metrics of the warming of the blob, that the task tells when it starts. Whoever creates the tasks
            /// of a blob tells them that the warming of the blob is [BlobWarmingMetrics#finished] when the tasks are done.
            /// @param orderWarmingTasksByBlobOffset whether the task is ordered by its offset in the blob, see [#orderingBlobOffset].
            /// It is decided when the tasks of the blob are created, as the key of a task
            /// in the queue must not change.
            WarmBlobByteRangeTask(
                Type type,
                BccBlob bccBlob,
                ByteRange byteRangeToWarm,
                BlobWarmingMetrics metrics,
                boolean orderWarmingTasksByBlobOffset,
                long timestampMillis,
                ActionListener<Void> listener
            ) {
                super(type, warmingTaskNumber.getAndIncrement());
                this.bccBlob = Objects.requireNonNull(bccBlob);
                this.byteRangeToWarm = byteRangeToWarm;
                this.timestampMillis = timestampMillis;
                this.metrics = metrics;
                this.orderWarmingTasksByBlobOffset = orderWarmingTasksByBlobOffset;
                this.listener = listener;
                logger.trace("{} {}: scheduled {} {}", warmingRun.shardId(), warmingRun.type(), bccBlob, byteRangeToWarm);
            }

            @Override
            long orderingBlobOffset() {
                return orderWarmingTasksByBlobOffset ? byteRangeToWarm.start() : 0L;
            }

            @Override
            public void onResponse(Releasable releasable) {
                metrics.started();
                var releasedListener = ActionListener.releaseAfter(listener, releasable);
                if (isCancelled()) {
                    releasedListener.onResponse(null);
                    return;
                }
                var cacheKey = new FileCacheKey(warmingRun.shardId(), bccBlob.primaryTerm(), bccBlob.blobName());
                var cacheBlobReader = directory.getCacheBlobReaderForWarming(bccBlob);
                fetchRange(cacheKey, cacheBlobReader, releasedListener.delegateResponse((l, e) -> {
                    if (ExceptionsHelper.unwrap(e, ResourceAlreadyUploadedException.class) != null) {
                        logger.debug(() -> "retrying " + bccBlob + " " + byteRangeToWarm + " from object store", e);
                        // retrying runs on {@link StatelessPlugin#FILL_VIRTUAL_BATCHED_COMPOUND_COMMIT_CACHE_THREAD_POOL}
                        // threads, but that is OK because fetchRange never blocks the calling thread. For search warming it may wait for
                        // another caller's fill, but only by completing the listener later: no thread is held.
                        fetchRange(cacheKey, cacheBlobReader, l);
                    } else {
                        l.onFailure(e);
                    }
                }));
            }

            private void fetchRange(FileCacheKey cacheKey, CacheBlobReader cacheBlobReader, ActionListener<Void> l) {
                // A per-file runner ensures at most warmByteRangePerFileConcurrency pages from this file queue in the
                // central runner at a time, so that files warmed later still get early pages into cache before the timeout expires.
                var perFileRunner = new ThrottledTaskRunner(
                    "warm-byte-range-per-file",
                    warmByteRangePerFileConcurrency,
                    warmByteRangeThrottledTaskRunner.asExecutor()
                );
                cacheService.fetchRange(
                    cacheKey,
                    byteRangeToWarm,
                    cacheBlobReader,
                    WarmBlobByteRangeTask.this,
                    writeBuffer::get,
                    totalBytesCopied::addAndGet,
                    perFileRunner.asExecutor(),
                    true,
                    timestampMillis,
                    awaitPendingFills,
                    l
                );
            }

            @Override
            public void onFailure(Exception e) {
                logger.warn(
                    () -> format("%s %s failed to warm blob %s %s", warmingRun.shardId(), warmingRun.type(), bccBlob, byteRangeToWarm),
                    e
                );
                listener.onFailure(e);
            }
        }

        protected boolean isCancelled() {
            return isStoreClosing.get();
        }
    }

    /// Base class for warming tasks that establishes priority of warming tasks.
    abstract static class AbstractWarmingTask implements ActionListener<Releasable>, Comparable<AbstractWarmingTask> {
        protected final Type type;
        protected final long position;

        AbstractWarmingTask(Type warmingType, long position) {
            this.type = warmingType;
            this.position = position;
        }

        /// The key to order this task by among the tasks of the same priority: the offset in its blob of the first byte this task warms
        /// when the tasks are ordered by it, see [SharedBlobCacheWarmingService#ORDER_WARMING_TASKS_BY_BLOB_OFFSET_SETTING], otherwise 0.
        /// The tasks that warm the start of a blob go before the ones deeper in a blob, so that a warming that has just started gets ahead
        /// of a warming that has already progressed. Tasks that are not tied to a blob offset have 0, so within a priority they go before
        /// the ordered tasks that are past the start of their blob, whatever their type: the order has to be the same for every pair of
        /// tasks to be a consistent order.
        long orderingBlobOffset() {
            return 0;
        }

        /// For two tasks x and y, x.compareTo(y) < 0 means that we need to warm x before y.
        @Override
        public int compareTo(AbstractWarmingTask that) {
            if (type.priority.isHigherThan(that.type.priority)) {
                return -1;
            }
            if (that.type.priority.isHigherThan(type.priority)) {
                return 1;
            }

            // Then the tasks that warm the start of a blob go before the ones deeper in a blob.
            final int byBlobOffset = Long.compare(orderingBlobOffset(), that.orderingBlobOffset());
            if (byBlobOffset != 0) {
                return byBlobOffset;
            }

            // Tasks with the same priority and blob offset will be executed in FIFO order using provided task position.
            // `position` can technically overflow but that would only result in a small amount of tasks having
            // wrong priorities for a short time period.
            // So we don't have any special logic for that.
            return Long.compare(position, that.position);
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof AbstractWarmingTask that)) return false;
            return position == that.position && type == that.type;
        }

        @Override
        public int hashCode() {
            return Objects.hash(type, position);
        }
    }
}
