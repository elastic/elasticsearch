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
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.settings.SettingsException;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.PrioritizedThrottledAsyncTaskRunner;
import org.elasticsearch.common.util.concurrent.ThrottledTaskRunner;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.LuceneFilesExtensions;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.metric.DoubleHistogram;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongUpDownCounter;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeout.TimeoutContext;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReader;
import org.elasticsearch.xpack.stateless.cache.reader.LazyRangeMissingHandler;
import org.elasticsearch.xpack.stateless.cache.reader.SequentialRangeMissingHandler;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.Blob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.BlobUploadSource;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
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
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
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
    public static final String SEARCH_RECOVERY_TIMEOUT_CONTEXT_ATTRIBUTE_KEY = "es_search_recovery_timeout_context";
    public static final String SEARCH_RECOVERY_SHARD_SIZE_ATTRIBUTE_KEY = "es_shard_size";
    private static final String SEARCH_RECOVERY_METRIC_ATTRIBUTES_DESCRIPTION = "the ["
        + SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY
        + "] wait outcome, the ["
        + SEARCH_RECOVERY_TIMEOUT_CONTEXT_ATTRIBUTE_KEY
        + "] timeout context and the ["
        + SEARCH_RECOVERY_SHARD_SIZE_ATTRIBUTE_KEY
        + "] shard data set size bucket";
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
        /** The initial timeout scheduled by {@link #searchRecoveryWarmingListener} elapsed before warming finished and re-evaluation
         * did not extend it. Warming continues alongside recovery.
         **/
        TIMEOUT_NOT_EXTENDED,
        /** The wait was extended at least once by re-evaluation, but the extended timeout also elapsed before warming finished.
         * Warming continues alongside recovery.
         **/
        TIMEOUT,
        /** The shard was closed while recovery waited for warming, so the wait ended without warming completing. */
        SHARD_CLOSED,
        /** Cancellation of the shard's recovery was requested while recovery waited for warming, so the wait ended early. */
        RECOVERY_CANCELLED,
        /** Warming completed before the deadline timeout elapsed, and then recovery started immediately. */
        WARMING_COMPLETE;

        /** @return whether the wait ended because a timeout elapsed, whether or not it had been extended */
        public boolean isTimeout() {
            return this == TIMEOUT || this == TIMEOUT_NOT_EXTENDED;
        }

        /// The outcome that the shard's state dictates for the wait of its search recovery on warming: [#SHARD_CLOSED] if it is
        /// closed, else [#RECOVERY_CANCELLED] if cancelling its recovery was requested, else `null`. Checked when the wait is
        /// registered and by its timeout task, because the hooks run only after the shard changed and can miss a wait.
        @Nullable
        private static SearchRecoveryWaitOutcome forShardLifecycle(IndexShard indexShard) {
            if (indexShard.state() == IndexShardState.CLOSED) {
                return SHARD_CLOSED;
            }
            if (indexShard.isRecoveryCancellationRequested()) {
                return RECOVERY_CANCELLED;
            }
            return null;
        }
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

    /// The `recoveryCancelled` signal for warming that no search recovery waits on: there is no wait whose cancellation could stop it.
    // package-private for tests
    static final BooleanSupplier NO_RECOVERY_WAIT_TO_CANCEL = () -> false;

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
    static final TimeValue EXTENDED_SHUTDOWN_PERIOD_CAP = TimeValue.timeValueMinutes(59);
    static final TimeValue REGULAR_SHUTDOWN_PERIOD_CAP = TimeValue.timeValueMinutes(14);

    /// When true, offline warming uses the longer shutdown-period defaults ([#EXTENDED_SHUTDOWN_PERIOD_CAP] caps) and enables
    /// disruption-aware SIGTERM handling.
    public static final Setting<Boolean> OFFLINE_WARMING_EXTEND_SHUTDOWN_PERIOD_ENABLED_SETTING = Setting.boolSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".extend_shutdown_period.enabled",
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    static TimeValue defaultShutdownPeriodCap(Settings settings) {
        return OFFLINE_WARMING_EXTEND_SHUTDOWN_PERIOD_ENABLED_SETTING.get(settings)
            ? EXTENDED_SHUTDOWN_PERIOD_CAP
            : REGULAR_SHUTDOWN_PERIOD_CAP;
    }

    /**
     * When enabled we will open engine earlier during search shard recovery such that new commits could be processed while offline
     * warming is still ongoing. Specifically, this unblocks prefetching while recovery is blocked on offline warming.
     */
    public static final Setting<Boolean> SEARCH_OFFLINE_WARMING_OPEN_ENGINE_DURING_WARMING_ENABLED_SETTING = Setting.boolSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".open_engine_during_warming.enabled",
        false,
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
     * calculation. Defaults to {@link #EXTENDED_SHUTDOWN_PERIOD_CAP} when {@link #OFFLINE_WARMING_EXTEND_SHUTDOWN_PERIOD_ENABLED_SETTING}
     * is enabled, otherwise {@link #REGULAR_SHUTDOWN_PERIOD_CAP}.
     */
    public static final Setting<TimeValue> SEARCH_RECOVERY_WARMING_GRACE_PERIOD_CAP_SETTING = Setting.timeSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".recovery_warming_grace_period_cap",
        SharedBlobCacheWarmingService::defaultShutdownPeriodCap,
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

    /// Whether the offline warming of a search shard recovery warms the early regions of every blob before the later regions of the
    /// others, instead of warming the blobs one after the other, so that a recovery that times out has the start of every blob in the
    /// cache. While enabled, the limits of the warming that apply to a single blob, like
    /// [#WARM_BYTE_RANGE_PER_FILE_CONCURRENCY_SETTING], may not apply. Applies to the tasks created after a change of the setting.
    /// Each mode has its own runner, both sized by [#WARM_BYTE_RANGE_THROTTLE_RATIO_SETTING], so while tasks created before and after a
    /// change of the setting overlap, up to twice that limit of byte-range fetches can be in flight.
    public static final Setting<Boolean> SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING = Setting.boolSetting(
        SEARCH_OFFLINE_WARMING_SETTING_PREFIX_NAME + ".early_regions_first.enabled",
        true,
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
     * Sizes the throttled task runners used by {@link AbstractWarmer.WarmBlobByteRangeTask} to fetch byte ranges into the cache, relative
     * to the size of the prewarm thread pool. The same limit applies to the runner used when the early regions are not warmed first
     * and to the ordered runner used when they are (see {@link #SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING}).
     * The resulting throttle limit is rounded down and capped to a minimum of 1, so even with a value of 0 we still allow
     * one in-flight fetch. Throttling these fetches prevents the byte-range warming path from saturating the prewarm thread pool
     * and starving other prewarming work.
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
     * <p>
     * Ignored while {@link #SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING} is enabled: the ordered runner then bounds how many
     * regions are fetched at a time, so no per-file limit is needed.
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
    private final PrioritizedThrottledAsyncTaskRunner<AbstractWarmingTask> orderedWarmByteRangeThrottledTaskRunner;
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
    private volatile boolean openEngineDuringWarmingEnabled;
    private volatile boolean searchOfflineWarmingEarlyRegionsFirstEnabled;
    private volatile boolean prewarmIndexShardForIdLookupsEnabled;
    private volatile long maxUploadPrewarmSize;
    private volatile int warmByteRangePerFileConcurrency;
    private final SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService;
    private final long nodeStartRelativeMillis;

    /// Shards whose search recovery is currently blocked waiting for warming (see [#searchRecoveryWarmingListener]), with the way to
    /// end that wait, which closing the shard ([#onShardClosing]) or a request to cancel its recovery
    /// ([#onRecoveryCancellationRequested]) uses.
    // package-private for tests
    final ConcurrentMap<IndexShard, Consumer<SearchRecoveryWaitOutcome>> shardsAwaitingRecoveryWarming = ConcurrentCollections
        .newConcurrentMap();

    /// Per-recovery offline-warming completion listener when [#SEARCH_OFFLINE_WARMING_OPEN_ENGINE_DURING_WARMING_ENABLED_SETTING]
    /// is enabled. Populated by [#startSearchRecoveryWarmingWithEarlyEngineOpen] and awaited by [#awaitSearchRecoveryOfflineWarming].
    /// Entries are removed automatically whenever the warming listener completes — normally, on timeout, on failure, or when the shard
    /// closes — so there is intentionally no separate abort path if recovery fails before `awaitSearchRecoveryOfflineWarming`.
    // package-private for tests
    final ConcurrentMap<IndexShard, SubscribableListener<Void>> pendingOfflineWarmings = ConcurrentCollections.newConcurrentMap();

    public SharedBlobCacheWarmingService(
        StatelessSharedBlobCacheService cacheService,
        ThreadPool threadPool,
        TelemetryProvider telemetryProvider,
        ClusterSettings clusterSettings,
        SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
    ) {
        this.cacheService = cacheService;
        this.threadPool = threadPool;
        // JvmInfo reports the JVM start as absolute time, while uptimes are measured on the relative clock, which has an arbitrary origin
        final long jvmAgeMillis = Math.max(0L, threadPool.absoluteTimeInMillis() - JvmInfo.jvmInfo().getStartTime());
        this.nodeStartRelativeMillis = threadPool.relativeTimeInMillis() - jvmAgeMillis;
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
        this.orderedWarmByteRangeThrottledTaskRunner = new PrioritizedThrottledAsyncTaskRunner<>(
            "warm_byte_range_ordered",
            warmByteRangeThrottleLimit,
            fetchExecutor,
            telemetryProvider.getMeterRegistry(),
            threadPool::relativeTimeInNanos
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
                "Time taken for blob cache warming to complete during search shard recovery, broken down by "
                    + SEARCH_RECOVERY_METRIC_ATTRIBUTES_DESCRIPTION,
                "s"
            );
        this.searchRecoveryWaitDurationMetric = telemetryProvider.getMeterRegistry()
            .registerDoubleHistogram(
                SEARCH_RECOVERY_WAIT_DURATION_METRIC,
                "Time search shard recovery waited for blob cache warming before resuming, broken down by "
                    + SEARCH_RECOVERY_METRIC_ATTRIBUTES_DESCRIPTION,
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
                "Number of BCC blobs currently warming (picked up by the executor but not yet warmed to the desired ratio), "
                    + "including the ones whose regions are waiting to be fetched",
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
        clusterSettings.initializeAndWatch(SEARCH_OFFLINE_WARMING_OPEN_ENGINE_DURING_WARMING_ENABLED_SETTING, value -> {
            logger.info("Search shards offline warming open engine during warming is now {}", value ? "enabled" : "disabled");
            this.openEngineDuringWarmingEnabled = value;
        });
        clusterSettings.initializeAndWatch(
            SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING,
            value -> this.searchOfflineWarmingEarlyRegionsFirstEnabled = value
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

    public void warmCacheBeforeUpload(BlobUploadSource source, ActionListener<Void> listener) {
        long totalSizeInBytes = source.length();
        long warmSize = Math.min(totalSizeInBytes, maxUploadPrewarmSize);
        if (warmSize == 0) {
            listener.onResponse(null);
            return;
        }
        var cacheKey = new FileCacheKey(source.shardId(), source.blob().primaryTerm(), source.blob().blobName());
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
                                source.getBytesByRange(
                                    absolutePos,
                                    Math.toIntExact(Math.min(len, totalSizeInBytes - regionOffset)),
                                    output
                                );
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
        warmCacheForShardRecoveryOrUnhollowing(type, indexShard, commit, directory, false, listener);
    }

    public void warmCacheForShardRecoveryOrUnhollowing(
        Type type,
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        boolean preWarmForIdLookup,
        ActionListener<Void> listener
    ) {
        warmCacheForShardOpen(type, indexShard, commit, directory, preWarmForIdLookup, NO_RECOVERY_WAIT_TO_CANCEL, listener);
    }

    public boolean isOpenEngineDuringWarmingEnabled() {
        return openEngineDuringWarmingEnabled;
    }

    /// Starts shard-open (header/footer) warming and offline byte-range warming in parallel, completing `shardOpenReadyListener` as soon
    /// as shard-open warming finishes (or the shared timeout expires) while holding full warming completion in [#pendingOfflineWarmings]
    /// for [#awaitSearchRecoveryOfflineWarming(IndexShard, ActionListener)].
    public void startSearchRecoveryWarmingWithEarlyEngineOpen(
        Supplier<ClusterState> clusterStateSupplier,
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        WarmingRatioProvider warmingRatioProvider,
        @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
        SourceShardWarmingInfo sourceShardWarmingInfo,
        ActionListener<Void> shardOpenReadyListener
    ) {
        final var allWarmingDone = new SubscribableListener<Void>();
        allWarmingDone.addListener(ActionListener.running(() -> pendingOfflineWarmings.remove(indexShard, allWarmingDone)));
        final var previous = pendingOfflineWarmings.put(indexShard, allWarmingDone);
        assert previous == null : "duplicate pending offline warming for " + indexShard.shardId();
        final ActionListener<Void> fullWarmingListener = ActionListener.wrap(ignored -> allWarmingDone.onResponse(null), e -> {
            logger.warn(() -> indexShard.shardId() + " search recovery offline warming failed", e);
            allWarmingDone.onResponse(null);
        });
        try {
            warmCacheForSearchShardRecovery(
                clusterStateSupplier,
                indexShard,
                commit,
                directory,
                warmingRatioProvider,
                endTargetsToWarm,
                sourceShardWarmingInfo,
                shardOpenReadyListener,
                fullWarmingListener
            );
        } catch (Throwable t) {
            pendingOfflineWarmings.remove(indexShard, allWarmingDone);
            throw t;
        }
    }

    public void awaitSearchRecoveryOfflineWarming(IndexShard indexShard, ActionListener<Void> listener) {
        if (indexShard.state() == IndexShardState.CLOSED) {
            listener.onFailure(new IndexShardClosedException(indexShard.shardId()));
            return;
        }
        final SubscribableListener<Void> pending = pendingOfflineWarmings.get(indexShard);
        if (pending == null) {
            listener.onResponse(null);
            return;
        }
        pending.addListener(listener.delegateFailureAndWrap((l, ignored) -> {
            if (indexShard.state() == IndexShardState.CLOSED) {
                l.onFailure(new IndexShardClosedException(indexShard.shardId()));
            } else {
                l.onResponse(null);
            }
        }), threadPool.generic(), null);
    }

    /**
     * Search shard recovery path: warms the blob cache for the recovered commit, completing {@code shardOpenReadyListener} once
     * cache warming for shard open finishes (or the timeout fires) and {@code fullWarmingListener} once full warming finishes (or the
     * timeout fires). {@code shardOpenReadyListener} always completes before {@code fullWarmingListener} is invoked. Warming failures from
     * either phase are routed to {@code fullWarmingListener}; {@code shardOpenReadyListener} still receives {@code onResponse(null)}
     * (except on thread-pool rejection). When {@code endTargetsToWarm} is non-null (internal replicated-files path),
     * {@link SearchRecoveryTimeoutCalculationService#searchRecoveryTimeout} decides whether to wait for warming up to a timeout, invoking
     * both listeners on {@link ThreadPool.Names#GENERIC}; otherwise both listeners complete immediately on the caller thread and warming
     * runs fire-and-forget via {@link ActionListener#noop()}. {@code sourceShardWarmingInfo} is the shutting-down relocation source's
     * answer for the warm-amount heuristic, if any.
     *
     * If the recovery is cancelled while it waits for warming, the wait ends at once and the warming stops early, instead of reading
     * from the object store for a recovery that is going to fail. The cache is then only partially warmed, so a caller whose recovery
     * resumes after the wait must check for cancellation before it goes on, and fail instead of starting the shard (see
     * {@code TransportStatelessUnpromotableRelocationAction}).
     *
     * Notice that this may synchronously invoke the listeners.
     */
    public void warmCacheForSearchShardRecovery(
        Supplier<ClusterState> clusterStateSupplier,
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        WarmingRatioProvider warmingRatioProvider,
        @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
        SourceShardWarmingInfo sourceShardWarmingInfo,
        ActionListener<Void> shardOpenReadyListener,
        ActionListener<Void> fullWarmingListener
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
        final String shardSizeBucket = shardSizeBucket(directory.estimateDataSetSizeInBytes());
        if (plan.awaitWarming()) {
            assert endTargetsToWarm != null;
            final var shardOpenReady = new SubscribableListener<Void>();
            final var fullWarmingDone = new SubscribableListener<Void>();
            final var metricAttributes = new SubscribableListener<Map<String, Object>>();
            // Set when the recovery's wait on this warming ends because the recovery was cancelled: the recovery fails right after, so
            // the warming that the wait covered stops early instead of reading from the object store for nothing.
            final var recoveryCancelled = new AtomicBoolean();
            // Timeout or full-warming finishing also unblocks shardOpenReady.
            fullWarmingDone.addListener(ActionListener.running(() -> shardOpenReady.onResponse(null)));
            // Run shardOpenReadyListener on generic first, then subscribe fullWarmingListener to fullWarmingDone so the two listeners
            // never overlap. When fullWarmingDone completes first (e.g. on timeout), this incurs one extra dispatch onto generic.
            shardOpenReady.addListener(
                ActionListener.runAfter(shardOpenReadyListener, () -> fullWarmingDone.addListener(fullWarmingListener)),
                threadPool.generic(),
                null
            );
            warmSearchCacheAndTimeIt(
                indexShard,
                commit,
                directory,
                warmingRatioProvider,
                endTargetsToWarm,
                () -> shardOpenReady.onResponse(null),
                metricAttributes,
                recoveryCancelled::get,
                searchRecoveryWarmingListener(
                    plan,
                    clusterStateSupplier,
                    indexShard,
                    directory,
                    totalBytesToWarm,
                    shardSizeBucket,
                    metricAttributes,
                    () -> recoveryCancelled.set(true),
                    fullWarmingDone
                )
            );
        } else {
            final var metricAttributes = new SearchRecoveryMetricAttributes(
                SearchRecoveryWaitOutcome.NO_WAIT,
                plan.timeoutContext(),
                shardSizeBucket
            ).toMap();
            warmSearchCacheAndTimeIt(
                indexShard,
                commit,
                directory,
                warmingRatioProvider,
                endTargetsToWarm,
                () -> {},
                SubscribableListener.newSucceeded(metricAttributes),
                NO_RECOVERY_WAIT_TO_CANCEL,
                ActionListener.noop()
            );
            searchRecoveryWaitDurationMetric.record(0.0, metricAttributes);
            shardOpenReadyListener.onResponse(null);
            fullWarmingListener.onResponse(null);
        }
    }

    /// This indirection is for test purposes (some tests check the listener type or wrap search recovery warming).
    ///
    /// `recoveryCancelled` turns true once the recovery's wait on this warming ended because the recovery was cancelled, which makes
    /// the warming stop early (see [#searchRecoveryWarmingListener]). It is passed down rather than looked up by shard so that it
    /// lives exactly as long as the warming it stops.
    protected void warmSearchCacheAndTimeIt(
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        WarmingRatioProvider warmingRatioProvider,
        @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
        Runnable onShardOpenReady,
        SubscribableListener<Map<String, Object>> warmDurationAttributes,
        BooleanSupplier recoveryCancelled,
        ActionListener<Void> fullWarmingListener
    ) {
        final var timedFullWarmingListener = timeSearchRecoveryWarming(
            threadPool.relativeTimeInMillis(),
            warmDurationAttributes,
            fullWarmingListener
        );
        try (var refs = new RefCountingListener(timedFullWarmingListener)) {
            // Enqueue shard-open warming before offline warming so initial header/footer tasks get earlier FIFO positions in
            // warmingTaskRunner. Tasks are not strictly serialized in this order: .cfs tasks scheduled asynchronously after .cfe reads
            // (and concurrent shard recoveries) share Type.SEARCH (Priority.NORMAL) with offline tasks and can still queue behind them.
            warmCacheForShardOpen(
                Type.SEARCH,
                indexShard,
                commit,
                directory,
                false,
                recoveryCancelled,
                ActionListener.runAfter(refs.acquire(), onShardOpenReady)
            );
            warmSearchCacheOffline(
                indexShard,
                commit,
                directory,
                warmingRatioProvider,
                endTargetsToWarm,
                recoveryCancelled,
                refs.acquire()
            );
        }
    }

    /**
     * Wraps {@code listener} (the one passed to {@link #warmSearchCacheAndTimeIt}) so that {@link #searchRecoveryWarmDurationMetric}
     * records how long warming took, irrespective of whether recovery itself resumed earlier due to a timeout. Recording waits for
     * {@code attributes}, because the timeout may still win the recovery wait after warming completed.
     */
    private ActionListener<Void> timeSearchRecoveryWarming(
        long startedMillis,
        SubscribableListener<Map<String, Object>> attributes,
        ActionListener<Void> listener
    ) {
        return ActionListener.runBefore(listener, () -> {
            final double durationSeconds = (threadPool.relativeTimeInMillis() - startedMillis) / 1000.0;
            attributes.andThenAccept(attributesMap -> searchRecoveryWarmDurationMetric.record(durationSeconds, attributesMap));
        });
    }

    protected void warmCacheForShardOpen(
        Type type,
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        boolean preWarmForIdLookup,
        BooleanSupplier recoveryCancelled,
        ActionListener<Void> listener
    ) {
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
            try {
                final boolean awaitPendingFills = type == Type.SEARCH;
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
                        recoveryCancelled,
                        listener
                    )
                ) {
                    warmer.run();
                }
            } finally {
                store.decRef();
            }
        }
    }

    protected void warmSearchCacheOffline(
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        WarmingRatioProvider warmingRatioProvider,
        @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
        BooleanSupplier recoveryCancelled,
        ActionListener<Void> listener
    ) {
        assert warmingRatioProvider != null : "warmingRatioProvider must not be null in search shard recovery path";
        // special search shard prewarming based on timestamp range of CCs (more recent data is warmed more)
        ShardId shardId = indexShard.shardId();
        Store store = indexShard.store();
        if (store.isClosing() || store.tryIncRef() == false) {
            listener.onFailure(
                new AlreadyClosedException("Failed to warm cache [" + Type.SEARCH + "] for " + shardId + ", store is closing")
            );
        } else {
            assert directory instanceof SearchDirectory || directory instanceof IndexBlobStoreCacheDirectory
                : "wrong directory " + directory + ", need directory that cannot fail when store is closed";
            try {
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
                                long resolvedTs = directory.resolveRegionTimestampMillis(
                                    referencedCompoundCommit.statelessCompoundCommitReference()
                                        .compoundCommit()
                                        .getTimestampFieldValueRange()
                                );
                                var offset = byteRangeToWarmForCC(warmingRatioProvider, referencedCompoundCommit, resolvedTs).end();
                                // blobSize is 0 as a sentinel until the bccBlobSizeConsumer fills it in;
                                // We use unknown timestamps here: timestamps are only relevant to timestamp-based eviction
                                // policies, which rely on internal files replicated content for search shards.
                                // This branch is only taken when replicated content is disabled.
                                targetsToWarm.merge(
                                    referencedCompoundCommit.statelessCompoundCommitReference().bccBlob(),
                                    WarmTarget.withUnknownTimestamp(offset, 0L),
                                    WarmTarget::merge
                                );
                            },
                            (blobFile, bccSize) -> {
                                assert targetsToWarm.containsKey(blobFile);
                                targetsToWarm.merge(blobFile, WarmTarget.withUnknownTimestamp(0L, bccSize), WarmTarget::merge);
                            },
                            l1.map(aVoid -> {
                                assert targetsToWarm.values().stream().allMatch(t -> t.blobSize() > 0);
                                return targetsToWarm;
                            })
                        );
                    } else {
                        l1.onResponse(endTargetsToWarm);
                    }
                })
                    .<Void>andThen(
                        (l2, targetsToWarmFinal) -> warmBlobOffsets(indexShard, directory, targetsToWarmFinal, recoveryCancelled, l2)
                    )
                    .addListener(listener);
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
     * Records {@link #searchRecoveryWaitDurationMetric} with the {@link SearchRecoveryWaitOutcome} that ended the wait: warming
     * completing ({@link SearchRecoveryWaitOutcome#WARMING_COMPLETE}), the timeout elapsing
     * ({@link SearchRecoveryWaitOutcome#TIMEOUT_NOT_EXTENDED}, or {@link SearchRecoveryWaitOutcome#TIMEOUT} if the wait was extended
     * first), or the shard being closed or its recovery cancelled. Whichever happens first wins. A warming failure that beats the
     * timeout also records the metric (attributed to {@link SearchRecoveryWaitOutcome#WARMING_COMPLETE}) and then fails
     * {@code resumeRecoveryListener}.
     *
     * <p>
     * Runs {@code onRecoveryCancelled} when the wait ends because the recovery was cancelled. The recovery then fails right after the
     * wait (see {@code TransportStatelessUnpromotableRelocationAction}), so the warming it waited on can stop early. It is not run after
     * any other outcome: the recovery goes on, and may not check for cancellation again, so a later cancellation must not stop the warming.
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
        Runnable onRecoveryCancelled,
        ActionListener<Void> resumeRecoveryListener
    ) {
        return searchRecoveryWarmingListener(
            initialPlan,
            clusterStateSupplier,
            indexShard,
            directory,
            bytesToWarm,
            shardSizeBucket(directory.estimateDataSetSizeInBytes()),
            ActionListener.noop(),
            onRecoveryCancelled,
            resumeRecoveryListener
        );
    }

    private ActionListener<Void> searchRecoveryWarmingListener(
        SearchRecoveryTimeout initialPlan,
        Supplier<ClusterState> clusterStateSupplier,
        IndexShard indexShard,
        BlobStoreCacheDirectory directory,
        long bytesToWarm,
        String shardSizeBucket,
        ActionListener<Map<String, Object>> metricAttributesListener,
        Runnable onRecoveryCancelled,
        ActionListener<Void> resumeRecoveryListener
    ) {
        assert initialPlan.awaitWarming();
        final long startedMillis = threadPool.relativeTimeInMillis();
        final long bytesWarmedAtStart = directory.totalBytesWarmedFromObjectStore();
        // The first of the events to complete `recoveryWait` decides the recorded outcome and metric attributes. The others are
        // discarded. Events:
        // - timeout: the scheduled task (possibly re-evaluated) completes it with TIMEOUT
        // - warming completing or failing (the listener passed to warmSearchCacheAndTimeIt): completes it with WARMING_COMPLETE
        // - shard closing (onShardClosing, or SearchRecoveryWaitOutcome#forShardLifecycle below if the shard closed before this wait was
        // registered): completes it with SHARD_CLOSED
        // - recovery cancellation requested (onRecoveryCancellationRequested, or SearchRecoveryWaitOutcome#forShardLifecycle below if it
        // was requested before this wait was registered): completes it with RECOVERY_CANCELLED
        final SubscribableListener<SearchRecoveryWaitResult> recoveryWait = new SubscribableListener<>();

        final var timeoutTask = new ReevaluatingTimeoutTask(
            clusterStateSupplier,
            indexShard,
            bytesToWarm,
            () -> directory.totalBytesWarmedFromObjectStore() - bytesWarmedAtStart,
            startedMillis,
            shardSizeBucket,
            initialPlan,
            recoveryWait
        );

        // Registered before the caller enqueues any warming, and deregistered however the wait ends. The registration carries the way to
        // end the wait, so that something other than the timeout or the warming (see [#onShardClosing]) completes it with the wait's
        // metric attributes filled in.
        final Consumer<SearchRecoveryWaitOutcome> endWait = outcome -> recoveryWait.onResponse(timeoutTask.waitResult(outcome, null));
        shardsAwaitingRecoveryWarming.put(indexShard, endWait);
        recoveryWait.addListener(ActionListener.running(() -> shardsAwaitingRecoveryWarming.remove(indexShard, endWait)));
        recoveryWait.addListener(metricAttributesListener.map(result -> result.metricAttributes().toMap()));
        recoveryWait.addListener(ActionListener.wrap(result -> {
            if (result.metricAttributes().outcome() == SearchRecoveryWaitOutcome.RECOVERY_CANCELLED) {
                onRecoveryCancelled.run();
            }
        }, e -> {
            assert false : e; // the wait is only ever completed with a result: a warming failure travels inside it
        }));

        timeoutTask.scheduleNextTimeoutReevaluation(initialPlan);

        final ActionListener<Void> resumeRecoveryByForkingToGeneric = new ThreadedActionListener<>(
            threadPool.generic(),
            resumeRecoveryListener
        );

        final ActionListener<SearchRecoveryWaitResult> recordOutcomeThenForkResumeToGeneric = resumeRecoveryByForkingToGeneric
            .delegateFailureAndWrap((delegate, result) -> {
                final var metricAttributes = result.metricAttributes();
                final var outcome = metricAttributes.outcome();
                assert outcome != SearchRecoveryWaitOutcome.NO_WAIT : "NO_WAIT is not recorded by a recovery wait";
                if (outcome.isTimeout()) {
                    final long dataSetSizeInBytes = directory.estimateDataSetSizeInBytes();
                    final long bytesWarmed = directory.totalBytesWarmedFromObjectStore() - bytesWarmedAtStart;
                    final String contextDescription = metricAttributes.timeoutContext().description();
                    // Note that bytesWarmed covers every object store warm on this directory, including the header/footer regions that
                    // are not part of the offline warming targets counted by bytesToWarm, so the two are not a ratio.
                    final long nowMillis = threadPool.relativeTimeInMillis();
                    final TimeValue totalWait = TimeValue.timeValueMillis(nowMillis - startedMillis);
                    final int otherShardsAwaitingWarming = shardsAwaitingRecoveryWarming.size();
                    final TimeValue nodeUptime = TimeValue.timeValueMillis(nowMillis - nodeStartRelativeMillis);
                    logger.warn(
                        new ESLogMessage(
                            "Search shard recovery cache warming timed out after [{}] ({}) for {}, "
                                + "shard data set size [{}], bytes to warm [{}], bytes warmed [{}], "
                                + "[{}] other shards awaiting warming, node uptime [{}]",
                            totalWait,
                            contextDescription,
                            indexShard.shardId(),
                            ByteSizeValue.ofBytes(dataSetSizeInBytes),
                            ByteSizeValue.ofBytes(bytesToWarm),
                            ByteSizeValue.ofBytes(bytesWarmed),
                            otherShardsAwaitingWarming,
                            nodeUptime
                        ).field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "shard", indexShard.shardId().toString())
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "warming_wait_millis", totalWait.millis())
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "warming_timeout_context", contextDescription)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "data_set_size_bytes", dataSetSizeInBytes)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "bytes_to_warm", bytesToWarm)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "bytes_warmed", bytesWarmed)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "other_shards_awaiting_warming", otherShardsAwaitingWarming)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "node_uptime_millis", nodeUptime.millis())
                    );
                }
                if (outcome == SearchRecoveryWaitOutcome.SHARD_CLOSED || outcome == SearchRecoveryWaitOutcome.RECOVERY_CANCELLED) {
                    logger.debug("Search shard recovery cache warming wait for {} ended early: [{}]", indexShard.shardId(), outcome);
                }
                recordSearchRecoveryWaitDuration(startedMillis, metricAttributes);
                if (result.warmingFailure() == null) {
                    delegate.onResponse(null);
                } else {
                    delegate.onFailure(result.warmingFailure());
                }
            });

        // Best-effort inline cleanup on every completion path; the result is intentionally ignored. If the timeout won, the task has
        // already fired and cancel() is a no-op; if warming won or failed, the latest task is still pending and cancel() stops it.
        // The outcome is already decided by SubscribableListener regardless, so a redundant or too-late cancel is harmless.
        recoveryWait.addListener(ActionListener.runBefore(recordOutcomeThenForkResumeToGeneric, timeoutTask::cancel));

        // {@link #onShardClosing} and {@link #onRecoveryCancellationRequested} miss a wait registered after they ran. The shard is CLOSED
        // before the first is called, and the cancellation flag is set before the second is, so checking the shard after registering means
        // either this check or the hook ends the wait. Done after subscribing so the outcome is recorded.
        final var lifecycleOutcome = SearchRecoveryWaitOutcome.forShardLifecycle(indexShard);
        if (lifecycleOutcome != null) {
            logger.debug(
                "{} ending the wait on search recovery warming, the shard closed "
                    + "or its recovery was cancelled before the wait started: [{}]",
                indexShard.shardId(),
                lifecycleOutcome
            );
            endWait.accept(lifecycleOutcome);
            return ActionListener.noop();
        }

        // warming finishing completes the wait with WARMING_COMPLETE, unless something else did first; a warming failure that beats the
        // timeout counts as WARMING_COMPLETE too, since the warming side ended the wait first, and propagates after the wait metric is
        // recorded.
        return new ActionListener<>() {
            @Override
            public void onResponse(Void ignored) {
                recoveryWait.onResponse(timeoutTask.waitResult(SearchRecoveryWaitOutcome.WARMING_COMPLETE, null));
            }

            @Override
            public void onFailure(Exception e) {
                recoveryWait.onResponse(timeoutTask.waitResult(SearchRecoveryWaitOutcome.WARMING_COMPLETE, e));
            }
        };
    }

    /// Ends the wait of the shard's search recovery on warming, if it is waiting, because the shard is closing. The recovery holds the
    /// shard lock for as long as it waits. Warming does not need the store, so it carries on in the background.
    ///
    /// Must be called once the shard is `CLOSED`, so that the resumed recovery fails.
    ///
    /// @param shard the shard that is closing
    public void onShardClosing(IndexShard shard) {
        endRecoveryWait(shard, SearchRecoveryWaitOutcome.SHARD_CLOSED);
    }

    /// Ends the wait of the shard's search recovery on warming, if it is waiting, because cancellation of its recovery was requested.
    /// Without this the recovery, and the shard lock it holds, would only stop once the wait timed out.
    ///
    /// @param shard the shard whose recovery cancellation was requested
    public void onRecoveryCancellationRequested(IndexShard shard) {
        endRecoveryWait(shard, SearchRecoveryWaitOutcome.RECOVERY_CANCELLED);
    }

    private void endRecoveryWait(IndexShard shard, SearchRecoveryWaitOutcome outcome) {
        final var endWait = shardsAwaitingRecoveryWarming.get(shard);
        if (endWait != null) {
            logger.debug("{} ending the wait on search recovery warming: [{}]", shard.shardId(), outcome);
            endWait.accept(outcome);
        }
    }

    private class ReevaluatingTimeoutTask implements Runnable {

        private final Supplier<ClusterState> clusterStateSupplier;
        private final IndexShard indexShard;
        private final long bytesToWarm;
        private final LongSupplier bytesWarmedSoFar;
        private final long startedMillis;
        private final String shardSizeBucket;
        private final SubscribableListener<SearchRecoveryWaitResult> recoveryWait;

        private volatile SearchRecoveryTimeout latestPlan;
        /** Whether re-evaluation extended the wait at least once; only written by the (sequentially scheduled) task runs. */
        private volatile boolean extended;
        private volatile Scheduler.ScheduledCancellable scheduledTask;

        ReevaluatingTimeoutTask(
            Supplier<ClusterState> clusterStateSupplier,
            IndexShard indexShard,
            long bytesToWarm,
            LongSupplier bytesWarmedSoFar,
            long startedMillis,
            String shardSizeBucket,
            SearchRecoveryTimeout initialPlan,
            SubscribableListener<SearchRecoveryWaitResult> recoveryWait
        ) {
            this.clusterStateSupplier = clusterStateSupplier;
            this.indexShard = indexShard;
            this.bytesToWarm = bytesToWarm;
            this.bytesWarmedSoFar = bytesWarmedSoFar;
            this.startedMillis = startedMillis;
            this.shardSizeBucket = shardSizeBucket;
            // Set up front, not in #scheduleNextTimeoutReevaluation, because the wait may end (and read #latestPlan for its metric
            // attributes) before that is first called.
            this.latestPlan = initialPlan;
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
            // Shard lifecycle is decided here, not by the timeout calculation: a shard that is going away did not time out.
            final var lifecycleOutcome = SearchRecoveryWaitOutcome.forShardLifecycle(indexShard);
            if (lifecycleOutcome != null) {
                recoveryWait.onResponse(waitResult(lifecycleOutcome, null));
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
                    extended = true;
                    scheduleNextTimeoutReevaluation(extendedPlan);
                    return;
                }
            } catch (Exception e) {
                // offline warming should not fail the recovery, so ignore the exception
                logger.warn("Search shard recovery offline warming failed.", e);
            }
            recoveryWait.onResponse(
                waitResult(extended ? SearchRecoveryWaitOutcome.TIMEOUT : SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED, null)
            );
        }

        SearchRecoveryWaitResult waitResult(SearchRecoveryWaitOutcome outcome, @Nullable Exception warmingFailure) {
            return new SearchRecoveryWaitResult(
                new SearchRecoveryMetricAttributes(outcome, latestPlan.timeoutContext(), shardSizeBucket),
                warmingFailure
            );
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

        void cancel() {
            scheduledTask.cancel();
        }
    }

    /// Records [#searchRecoveryWaitDurationMetric] for a wait that started at `startedMillis`.
    private void recordSearchRecoveryWaitDuration(long startedMillis, SearchRecoveryMetricAttributes metricAttributes) {
        searchRecoveryWaitDurationMetric.record((threadPool.relativeTimeInMillis() - startedMillis) / 1000.0, metricAttributes.toMap());
    }

    private static final long SHARD_SIZE_100MIB = ByteSizeUnit.MB.toBytes(100);
    private static final long SHARD_SIZE_1GIB = ByteSizeUnit.GB.toBytes(1);
    private static final long SHARD_SIZE_10GIB = ByteSizeUnit.GB.toBytes(10);
    private static final long SHARD_SIZE_50GIB = ByteSizeUnit.GB.toBytes(50);

    static String shardSizeBucket(long dataSetSizeInBytes) {
        assert dataSetSizeInBytes >= 0 : "was " + dataSetSizeInBytes;
        if (dataSetSizeInBytes <= SHARD_SIZE_100MIB) {
            return "<=100MiB";
        } else if (dataSetSizeInBytes <= SHARD_SIZE_1GIB) {
            return "<=1GiB";
        } else if (dataSetSizeInBytes <= SHARD_SIZE_10GIB) {
            return "<=10GiB";
        } else if (dataSetSizeInBytes <= SHARD_SIZE_50GIB) {
            return "<=50GiB";
        } else {
            return ">50GiB";
        }
    }

    /// Shared by [#searchRecoveryWaitDurationMetric] and [#searchRecoveryWarmDurationMetric] so that both histograms of a search shard
    /// recovery break down the same way.
    private record SearchRecoveryMetricAttributes(
        SearchRecoveryWaitOutcome outcome,
        TimeoutContext timeoutContext,
        String shardSizeBucket
    ) {
        Map<String, Object> toMap() {
            return Map.of(
                SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY,
                outcome.name(),
                SEARCH_RECOVERY_TIMEOUT_CONTEXT_ATTRIBUTE_KEY,
                timeoutContext.name(),
                SEARCH_RECOVERY_SHARD_SIZE_ATTRIBUTE_KEY,
                shardSizeBucket
            );
        }
    }

    /// Whichever event ends the search recovery wait first (the timeout, warming completing or failing, or the shard closing) decides all
    /// of it at once, so that the metric attributes cannot change while the others are still running.
    private record SearchRecoveryWaitResult(SearchRecoveryMetricAttributes metricAttributes, @Nullable Exception warmingFailure) {}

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
        BooleanSupplier recoveryCancelled,
        ActionListener<Void> listener
    ) {
        try (RefCountingListener listeners = new RefCountingListener(listener)) {
            // Warm from the start of the blob through the computed end. We used to skip the first cache region, assuming
            // readReferencedCompoundCommitsUsingCache had fully populated it; header-sized reads can leave gaps in that region,
            // so searches can miss until the full range is forced into cache (see RecoveryWarmer#shouldSkipLocationWarming for SEARCH).
            targetsToWarmPerBlobFile.forEach((bccBlob, warmTarget) -> {
                if (warmTarget.endOffset() > 0) {
                    warmBlobByteRange(indexShard, bccBlob, warmTarget, directory, recoveryCancelled, listeners.acquire());
                }
            });
        }
    }

    private void warmBlobByteRange(
        IndexShard indexShard,
        BccBlob bccBlob,
        WarmTarget target,
        BlobStoreCacheDirectory directory,
        BooleanSupplier recoveryCancelled,
        ActionListener<Void> listener
    ) {
        final Store store = indexShard.store();
        final ShardId shardId = indexShard.shardId();
        final Type type = Type.SEARCH;
        if (store.isClosing()) {
            listener.onFailure(new AlreadyClosedException("Failed to warm cache [" + type + "] for " + shardId + ", store is closing"));
        } else {
            final var warmingRun = new WarmingRun(
                type,
                shardId,
                "prewarm",
                Map.of("prewarming_type", type.name(), "es_prewarming_type", type.name(), WARMING_TYPE_ATTRIBUTE_KEY, "offline")
            );
            try (
                var warmer = new BlobByteRangeWarmer(warmingRun, bccBlob, target, store::isClosing, recoveryCancelled, directory, listener)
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

    private class ShardWarmer extends AbstractWarmer {

        private final ConcurrentMap<BlobRegion, BlobRangesQueue> queues = new ConcurrentHashMap<>();
        private final IndexShard indexShard;
        private final Map<String, BlobLocation> filesToWarm;
        private final int segmentCount;
        protected final AtomicLong skippedTasksCount = new AtomicLong(0L);
        private final boolean preWarmForIdLookup;
        private final BooleanSupplier recoveryCancelled;

        ShardWarmer(
            WarmingRun warmingRun,
            IndexShard indexShard,
            Supplier<Boolean> isStoreClosing,
            Map<String, BlobLocation> filesToWarm,
            BlobStoreCacheDirectory directory,
            boolean preWarmForIdLookup,
            boolean awaitPendingFills,
            BooleanSupplier recoveryCancelled,
            ActionListener<Void> listener
        ) {
            super(warmingRun, isStoreClosing, directory, awaitPendingFills, listener);
            this.recoveryCancelled = recoveryCancelled;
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
                // for search recovery this warming is part of what the recovery waits on, together with the offline warming: it stops
                // once that wait has ended because the recovery was cancelled
                || recoveryCancelled.getAsBoolean();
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
            HashMap<Blob, Long> locations = new HashMap<>();
            for (BlobLocation location : locationsToWarm) {
                // compute the largest position in the blob that needs to be warmed
                locations.compute(location.blob(), (blob, existingLength) -> {
                    long embeddedEndOffset = location.offset() + location.fileLength();
                    if (existingLength == null) {
                        return embeddedEndOffset;
                    } else {
                        return Math.max(embeddedEndOffset, existingLength);
                    }
                });

            }

            locations.forEach((blob, length) -> {
                int endingRegion = cacheService.getEndingRegion(length);
                for (int i = 0; i <= endingRegion; i++) {
                    scheduleWarmingTask(new WarmBlobRegionTask(warmingRun.type, blob, i, listeners.acquire()));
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

    /**
     * Warms the first {@link WarmTarget#endOffset()} bytes (a prefix) of the blob file.
     * The caller must ensure that the end offset does not exceed the length of the blob file.
     */
    private class BlobByteRangeWarmer extends SharedBlobCacheWarmingService.AbstractWarmer {
        private final BccBlob bccBlob;
        private final WarmTarget target;
        private final Map<String, Object> bccSizeAttributes;
        private final BooleanSupplier recoveryCancelled;

        BlobByteRangeWarmer(
            SharedBlobCacheWarmingService.WarmingRun warmingRun,
            BccBlob bccBlob,
            WarmTarget warmTarget,
            Supplier<Boolean> isStoreClosing,
            BooleanSupplier recoveryCancelled,
            BlobStoreCacheDirectory directory,
            ActionListener<Void> listener
        ) {
            super(warmingRun, isStoreClosing, directory, true, listener);
            this.recoveryCancelled = recoveryCancelled;
            assert warmTarget.blobSize() > 0 : "warm target blob size [" + warmTarget.blobSize() + "] must be resolved before warming";
            assert warmTarget.endOffset() > 0 : "warm target end offset [" + warmTarget.endOffset() + "] must be positive";
            assert warmTarget.endOffset() <= warmTarget.blobSize()
                : "warm target end offset [" + warmTarget.endOffset() + "] exceeds blob size [" + warmTarget.blobSize() + "]";
            this.bccBlob = bccBlob;
            this.target = warmTarget;
            this.bccSizeAttributes = Map.of(BCC_SIZE_ATTRIBUTE_KEY, bccSizeBucket(warmTarget.blobSize()));
        }

        void run() {
            scheduleWarmingTask(new WarmBlobByteRangeTask(bccBlob, target, bccSizeAttributes, listeners.acquire()));
        }

        @Override
        protected boolean isCancelled() {
            return super.isCancelled() || recoveryCancelled.getAsBoolean();
        }

        @Override
        protected void onWarmingSuccess(long duration) {
            warmingRatioMetric.record((double) target.endOffset() / target.blobSize(), bccSizeAttributes);
            warmingRequestedBytesTotalMetric.incrementBy(target.endOffset(), bccSizeAttributes);
            logger.log(
                duration >= 5000 ? Level.INFO : Level.DEBUG,
                "offline warming {} {} warming {} completed in {} ms ({}, {} tasks, {} bytes copied to cache)",
                warmingRun.shardId(),
                warmingRun.type(),
                bccBlob.termAndGeneration(),
                duration,
                ByteRange.of(0, target.endOffset()),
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
            private final Blob blob;
            private final int region;
            private final ActionListener<Void> listener;

            WarmBlobRegionTask(Type type, Blob blob, int region, ActionListener<Void> listener) {
                super(type, warmingTaskNumber.getAndIncrement());
                assert region >= 0 : region;
                this.blob = Objects.requireNonNull(blob);
                this.region = region;
                this.listener = listener;

                logger.trace("{} {}: scheduled {} region {}", warmingRun.shardId(), warmingRun.type(), blob, region);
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

                var cacheKey = new FileCacheKey(warmingRun.shardId(), blob.primaryTerm(), blob.blobName());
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
                            directory.getCacheBlobReaderForWarming(blob),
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
                    () -> format("%s %s failed to warm blob %s region %d", warmingRun.shardId(), warmingRun.type(), blob, region),
                    e
                );
                listener.onFailure(e);
            }

            @Override
            public String toString() {
                return "WarmBlobRegionTask{blob=" + blob + ", region=" + region + "}";
            }
        }

        /**
         * Warms in cache all pending file locations of a given blob region.
         */
        protected class WarmingTask extends AbstractWarmingTask {

            private final BlobRangesQueue queue;
            private final BlobRegion blobRegion;

            WarmingTask(Type type, BlobRangesQueue queue) {
                super(type, warmingTaskNumber.getAndIncrement());
                this.queue = Objects.requireNonNull(queue);
                this.blobRegion = queue.blobRegion;
                logger.trace("{} {}: scheduled {}", warmingRun.shardId(), warmingRun.type(), blobRegion);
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
            private final Map<String, Object> bccSizeAttributes;
            // pinned when the task is created, so that the task releases its slot and orders its fetches consistently
            private final boolean earlyRegionsFirst = searchOfflineWarmingEarlyRegionsFirstEnabled;

            WarmBlobByteRangeTask(
                BccBlob bccBlob,
                WarmTarget target,
                Map<String, Object> bccSizeAttributes,
                ActionListener<Void> listener
            ) {
                super(warmingRun.type, warmingTaskNumber.getAndIncrement());
                this.bccBlob = Objects.requireNonNull(bccBlob);
                // the warmed range is always the prefix [0, endOffset) of the blob
                this.byteRangeToWarm = ByteRange.of(0, target.endOffset());
                this.timestampMillis = target.timestampMillis();
                this.bccSizeAttributes = bccSizeAttributes;
                enqueuedBccBlobsMetric.add(1, bccSizeAttributes);
                this.listener = listener;
                logger.trace("{} {}: scheduled {} {}", warmingRun.shardId(), warmingRun.type(), bccBlob, byteRangeToWarm);
            }

            @Override
            public void onResponse(Releasable releasable) {
                runningBccBlobsMetric.add(1, bccSizeAttributes);
                enqueuedBccBlobsMetric.add(-1, bccSizeAttributes);
                final var metricsListener = ActionListener.runBefore(listener, () -> {
                    runningBccBlobsMetric.add(-1, bccSizeAttributes);
                    doneBccBlobsMetric.incrementBy(1, bccSizeAttributes);
                });
                // When the regions are ordered by blob offset, the slot is held only while the regions are submitted to the ordered
                // runner, and not until the whole range is warmed, as the runner bounds how many regions are fetched at a time.
                // Otherwise, the blobs of newer recoveries would wait for a slot behind the blobs that are being warmed, and their
                // early regions would never reach the ordered runner.
                final var byteRangeWarmedListener = earlyRegionsFirst
                    ? metricsListener
                    : ActionListener.releaseAfter(metricsListener, releasable);
                try {
                    if (isCancelled()) {
                        byteRangeWarmedListener.onResponse(null);
                        return;
                    }
                    var cacheKey = new FileCacheKey(warmingRun.shardId(), bccBlob.primaryTerm(), bccBlob.blobName());
                    var cacheBlobReader = directory.getCacheBlobReaderForWarming(bccBlob);
                    fetchRange(cacheKey, cacheBlobReader, byteRangeWarmedListener.delegateResponse((l, e) -> {
                        if (ExceptionsHelper.unwrap(e, ResourceAlreadyUploadedException.class) != null) {
                            logger.debug(() -> "retrying " + bccBlob + " " + byteRangeToWarm + " from object store", e);
                            // retrying runs on {@link StatelessPlugin#FILL_VIRTUAL_BATCHED_COMPOUND_COMMIT_CACHE_THREAD_POOL}
                            // threads, but that is OK because fetchRange never blocks the calling thread. For search warming it may wait
                            // for another caller's fill, but only by completing the listener later: no thread is held.
                            fetchRange(cacheKey, cacheBlobReader, l);
                        } else {
                            l.onFailure(e);
                        }
                    }));
                } finally {
                    // Otherwise, the slot is released by byteRangeWarmedListener, when the byte range is warmed
                    if (earlyRegionsFirst) {
                        releasable.close();
                    }
                }
            }

            private void fetchRange(FileCacheKey cacheKey, CacheBlobReader cacheBlobReader, ActionListener<Void> l) {
                cacheService.fetchRange(
                    cacheKey,
                    byteRangeToWarm,
                    cacheBlobReader,
                    WarmBlobByteRangeTask.this,
                    writeBuffer::get,
                    totalBytesCopied::addAndGet,
                    newFetchExecutor(),
                    regionFetchScheduler(),
                    true,
                    timestampMillis,
                    awaitPendingFills,
                    l
                );
            }

            private Executor newFetchExecutor() {
                if (earlyRegionsFirst) {
                    // The ordered runner bounds how many regions are fetched at a time, so no per-file limit is needed. It also runs the
                    // fetch of each region on a prewarm thread, so the read runs inline on that thread (holding it until the region is
                    // fetched) instead of being dispatched to the prewarm pool a second time.
                    return EsExecutors.DIRECT_EXECUTOR_SERVICE;
                } else {
                    // A per-file runner ensures at most warmByteRangePerFileConcurrency pages from this file queue in the
                    // central runner at a time, so that files warmed later still get early pages into cache before the timeout expires.
                    return new ThrottledTaskRunner(
                        "warm-byte-range-per-file",
                        warmByteRangePerFileConcurrency,
                        warmByteRangeThrottledTaskRunner.asExecutor()
                    ).asExecutor();
                }
            }

            private StatelessSharedBlobCacheService.RegionFetchScheduler regionFetchScheduler() {
                // The work of each region, which allocates the region in the cache and fetches it, waits in the ordered runner, so the
                // early regions of every file go before the later regions of the others. Otherwise, all the regions of the range are
                // allocated right away.
                return earlyRegionsFirst ? this::scheduleRegion : StatelessSharedBlobCacheService.RegionFetchScheduler.IMMEDIATE;
            }

            private void scheduleRegion(
                long regionBlobOffset,
                Consumer<ActionListener<Boolean>> regionFetch,
                ActionListener<Boolean> listener
            ) {
                orderedWarmByteRangeThrottledTaskRunner.enqueueTask(
                    new WarmByteRangeFetch(type, regionBlobOffset, warmingTaskNumber.getAndIncrement(), regionListener -> {
                        if (isCancelled()) {
                            regionListener.onResponse(false);
                        } else {
                            regionFetch.accept(regionListener);
                        }
                    }, listener)
                );
            }

            @Override
            public void onFailure(Exception e) {
                enqueuedBccBlobsMetric.add(-1, bccSizeAttributes);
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

    /// The fetch of a region in the ordered byte range warming runner, ordered by type priority, then blob offset of its region, then FIFO.
    /// It holds its slot in the runner until its region is fetched. It is an [AbstractWarmingTask] so that it shares its ordering, but it
    /// is run by a dedicated runner, as it is the fetch of a single region rather than the warming of a whole blob.
    // package-private for tests
    static final class WarmByteRangeFetch extends AbstractWarmingTask {
        private final long blobOffset;
        private final Consumer<ActionListener<Boolean>> regionFetch;
        private final ActionListener<Boolean> listener;

        /// @param regionFetch allocates the region in the cache and fetches it, and completes the listener it is given when done
        /// @param listener completed when the region is fetched, or if the fetch of the region could not be run
        WarmByteRangeFetch(
            Type type,
            long blobOffset,
            long position,
            Consumer<ActionListener<Boolean>> regionFetch,
            ActionListener<Boolean> listener
        ) {
            super(type, position);
            this.blobOffset = blobOffset;
            this.regionFetch = regionFetch;
            this.listener = listener;
        }

        @Override
        public void onResponse(Releasable releasable) {
            regionFetch.accept(ActionListener.releaseAfter(listener, releasable));
        }

        @Override
        public void onFailure(Exception e) {
            // the fetch of the region could not be run, e.g. the executor rejected it, so the listener must still be completed
            logger.warn(() -> format("failed to run %s", this), e);
            listener.onFailure(e);
        }

        @Override
        long blobOffset() {
            return blobOffset;
        }

        @Override
        public String toString() {
            return "WarmByteRangeFetch{type=" + type + ", blobOffset=" + blobOffset + ", position=" + position + "}";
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

        /// Offset in the blob of the data this task warms, used to order tasks of the same priority. It is 0 for tasks that are not
        /// ordered by blob offset, which leaves their FIFO order unchanged.
        long blobOffset() {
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

            final int byBlobOffset = Long.compare(blobOffset(), that.blobOffset());
            if (byBlobOffset != 0) {
                return byBlobOffset;
            }

            // Tasks with the same priority will be executed in FIFO order using provided task position.
            // `position` can technically overflow but that would only result in a small amount of tasks having
            // wrong priorities for a short time period.
            // So we don't have any special logic for that.
            return Long.compare(position, that.position);
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof AbstractWarmingTask that)) return false;
            return position == that.position && type == that.type && blobOffset() == that.blobOffset();
        }

        @Override
        public int hashCode() {
            return Objects.hash(type, position, blobOffset());
        }
    }
}
