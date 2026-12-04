/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.UnavailableShardsException;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.TransportActions;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.TriConsumer;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.AbstractAsyncTask;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThrottledTaskRunner;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.EngineException;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.GlobalCheckpointListeners;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.index.store.LuceneFilesExtensions;
import org.elasticsearch.indices.IndexClosedException;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.recovery.RecoveryCommitTooNewException;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.xpack.stateless.StatelessFeatures;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.action.GetVirtualBatchedCompoundCommitChunkRequest;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;
import org.elasticsearch.xpack.stateless.engine.HollowIndexEngine;
import org.elasticsearch.xpack.stateless.engine.IndexEngine;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.StatelessCommitRef;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.recovery.HollowShardRecoveryState;
import org.elasticsearch.xpack.stateless.recovery.RegisterCommitResponse;
import org.elasticsearch.xpack.stateless.utils.WaitForVersion;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BinaryOperator;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;

/**
 * Handles uploading new storage commits to the blob store, and tracks the lifetime of old commits until they can be safely deleted.
 * Old commits are safe to delete when search shards are no longer using them, in favor of newer commits.
 */
public class StatelessCommitService extends AbstractLifecycleComponent implements ClusterStateListener {

    private static final Logger logger = LogManager.getLogger(StatelessCommitService.class);

    /** How long an indexing shard should not have sent new commit notifications in order to be deemed as inactive. */
    public static final Setting<TimeValue> SHARD_INACTIVITY_DURATION_TIME_SETTING = Setting.positiveTimeSetting(
        "stateless.shard.inactivity.duration",
        TimeValue.timeValueMinutes(10),
        Setting.Property.NodeScope
    );

    /** How frequently we check for inactive indexing shards, and potentially send requests for in-use commits to the search shards. */
    public static final Setting<TimeValue> SHARD_INACTIVITY_MONITOR_INTERVAL_TIME_SETTING = Setting.positiveTimeSetting(
        "stateless.shard.inactivity.monitor.interval",
        TimeValue.timeValueMinutes(30),
        Setting.Property.NodeScope
    );

    public static final Setting<Integer> STATELESS_UPLOAD_MAX_AMOUNT_COMMITS = Setting.intSetting(
        "stateless.upload.max_commits",
        100, // 100 means the 300s below should always kick in - this is then just a safety net.
        0,
        Setting.Property.NodeScope
    );

    /// Controls uploads of VBCC based on the size. A VBCC that is bigger than the threshold is uploaded after appending the latest commit.
    /// Size of VBCC does not include copied generational files, see
    /// [VirtualBatchedCompoundCommit#sizeInBytesExcludingCopiedGenerationalFiles].
    /// Note that a smaller VBCC can be uploaded based on the `max_commits` and `max_age` settings.
    public static final Setting<ByteSizeValue> STATELESS_UPLOAD_MAX_SIZE = Setting.byteSizeSetting(
        "stateless.upload.max_size",
        ByteSizeValue.ofMb(15),
        ByteSizeValue.ZERO,
        ByteSizeValue.ofGb(1),
        Setting.Property.NodeScope
    );

    /**
     * How long can a VBCC exists before the upload monitor task can trigger its upload
     */
    public static final Setting<TimeValue> STATELESS_UPLOAD_VBCC_MAX_AGE = Setting.positiveTimeSetting(
        "stateless.upload.max_age",
        TimeValue.timeValueSeconds(300),
        Setting.Property.NodeScope
    );

    /**
     * How frequently the upload monitor should check the age of current VBCC and potentially trigger its upload
     */
    public static final Setting<TimeValue> STATELESS_UPLOAD_MONITOR_INTERVAL = Setting.positiveTimeSetting(
        "stateless.upload.monitor.interval",
        TimeValue.timeValueSeconds(30),
        Setting.Property.NodeScope
    );

    /**
     * Enables the lucene files headers/footers replication feature in order to speedup recovery.
     *
     * NOTE: once this is enabled, the project produces CC files in a new format.
     * This format can not be interpreted by the old readers.
     * Hence, all nodes must be upgraded to a new enough version understanding the new format prior to enabling this flag.
     */
    public static final Setting<Boolean> STATELESS_COMMIT_USE_INTERNAL_FILES_REPLICATED_CONTENT = Setting.boolSetting(
        "stateless.commit.use_internal_files_replicated_content",
        true,
        Setting.Property.NodeScope
    );

    /**
     * How long to wait for a global checkpoint listener to be notified before triggering a translog sync and retrying (without timeout).
     */
    public static final Setting<TimeValue> STATELESS_GCP_LISTENER_TRANSLOG_SYNC_TIMEOUT = Setting.positiveTimeSetting(
        "stateless.gcp.listener.translog.sync.timeout",
        TimeValue.timeValueSeconds(1),
        Setting.Property.NodeScope
    );

    /**
     * Maximum number of retries to attempt when an IO error is encountered during upload, before failing the shard.
     */
    public static final Setting<Integer> STATELESS_UPLOAD_MAX_IO_ERROR_RETRIES = Setting.intSetting(
        "stateless.upload.max_io_error_retries",
        5,
        Setting.Property.NodeScope
    );

    /**
     * Log at INFO with upload phase timings when a batched compound commit upload exceeds this total wall-clock time.
     * Set to {@link TimeValue#ZERO} to disable.
     */
    public static final Setting<TimeValue> STATELESS_UPLOAD_SLOW_LOG_THRESHOLD = Setting.timeSetting(
        "stateless.upload.slow_log_threshold",
        TimeValue.timeValueSeconds(30),
        TimeValue.ZERO,
        Setting.Property.NodeScope
    );

    /**
     * Maximum time to wait for the search tier to respond to a new-uploaded-commit notification before closing the
     * {@link VirtualBatchedCompoundCommit} (and thus freeing its local Lucene files). The VBCC is closed as soon as the notification
     * response is received from the search tier, or when this timeout elapses (whichever happens first). A value of {@code 0} closes
     * the VBCC immediately and effectively restores the previous behavior.
     * <p>
     * Note: translog file release is <em>not</em> deferred by this setting — it happens immediately when the BCC upload completes,
     * via {@link ShardCommitState#markBccUploaded}.
     */
    public static final Setting<TimeValue> STATELESS_UPLOAD_RELEASE_FILES_AFTER_NOTIFICATION_TIMEOUT = Setting.timeSetting(
        "stateless.upload.release_files_after_notification_timeout",
        TimeValue.timeValueSeconds(5),
        TimeValue.ZERO,
        Setting.Property.NodeScope
    );

    /// Controls when the first commit of a new batched compound commit copies forward the generational files of an older blob that the
    /// commit references only through those files. They are copied when the bytes of the older blob that the commit no longer references
    /// are at least this ratio times the bytes to copy, see [CompactingGenerationalFilesCopyPolicy]. `0` copies them whenever only
    /// generational files keep the older blob alive. Regardless of this setting, the commit of a relocation handoff or of a hollowing
    /// copies all generational files, and so does every commit while a node of the cluster does not support reading the generational
    /// files of a commit from several blobs (see [StatelessFeatures#GENERATIONAL_FILES_IN_MULTIPLE_BCCS]).
    public static final Setting<Double> STATELESS_GENERATIONAL_FILES_COMPACTION_RATIO = Setting.doubleSetting(
        "stateless.generational_files.compaction.ratio",
        1.0d,
        0.0d,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final String BCC_NOTIFICATION_TIME_HISTOGRAM_METRIC = "es.bcc.notification_time.histogram";
    public static final String NOTIFICATION_UPLOADED_ATTRIBUTE_KEY = "es_notification_uploaded";

    private final ClusterService clusterService;
    private final ObjectStoreService objectStoreService;
    private final IndicesService indicesService;
    private final Supplier<String> ephemeralNodeIdSupplier;
    private final Function<ShardId, Optional<IndexShardRoutingTable>> shardRoutingFinder;
    private final ThreadPool threadPool;
    private final StatelessCommitNotificationPublisher statelessCommitNotificationPublisher;
    // We don't do null checks when reading from this sub-map because we hold a commit reference while files are being uploaded. This will
    // prevent commit deletion in the interim.
    private final ConcurrentHashMap<ShardId, ShardCommitState> shardsCommitsStates = new ConcurrentHashMap<>();
    private final ConcurrentMap<ShardId, Consumer<Long>> commitNotificationSuccessListeners = new ConcurrentHashMap<>();
    private final StatelessCommitCleaner commitCleaner;

    private final WaitForVersion waitForClusterStateVersion = new WaitForVersion();

    private final TimeValue shardInactivityDuration;
    private final TimeValue shardInactivityMonitorInterval;
    private final ShardInactivityMonitor shardInactivityMonitor;
    private final SharedBlobCacheWarmingService cacheWarmingService;
    private Scheduler.Cancellable scheduledShardInactivityMonitorFuture;
    private final TimeValue virtualBccUploadMaxAge;
    private final TimeValue gcpListenerTranslogSyncTimeout;
    private final ScheduledUploadMonitor scheduledUploadMonitor;
    private final int bccMaxAmountOfCommits;
    private final long bccUploadMaxSizeInBytes;
    private final int bccUploadMaxIoRetries;
    private final long bccUploadSlowLogThresholdMillis;
    private final TimeValue releaseFilesAfterNotificationTimeout;
    private final boolean useInternalFilesReplicatedContent;
    private final FeatureService featureService;
    private volatile double generationalFilesCompactionRatio;
    private final int cacheRegionSizeInBytes;
    private final BccUploadMetrics metrics;
    private final LongHistogram bccNotificationTimeHistogram;

    /**
     * An estimate of the maximum size in bytes that the header and replicated contents are likely to fill in a region. This is used when a
     * commit is appended to a virtual batched compound commit in order to determine if an internal file is contained within the same region
     * as the header and replicated content, in which case there is no need to replicate content for that file.
     */
    private final int estimatedMaxHeaderSizeInBytes;

    public StatelessCommitService(
        Settings settings,
        ObjectStoreService objectStoreService,
        ClusterService clusterService,
        IndicesService indicesService,
        Client client,
        StatelessCommitCleaner commitCleaner,
        StatelessSharedBlobCacheService cacheService,
        SharedBlobCacheWarmingService cacheWarmingService,
        TelemetryProvider telemetryProvider,
        FeatureService featureService
    ) {
        this(
            settings,
            clusterService,
            objectStoreService,
            indicesService,
            () -> clusterService.localNode().getEphemeralId(),
            (shardId) -> shardRoutingTableFunction(clusterService, shardId),
            clusterService.threadPool(),
            client,
            commitCleaner,
            cacheService,
            cacheWarmingService,
            telemetryProvider,
            featureService
        );
    }

    public StatelessCommitService(
        Settings settings,
        ClusterService clusterService,
        ObjectStoreService objectStoreService,
        IndicesService indicesService,
        Supplier<String> ephemeralNodeIdSupplier,
        Function<ShardId, Optional<IndexShardRoutingTable>> shardRouting,
        ThreadPool threadPool,
        Client client,
        StatelessCommitCleaner commitCleaner,
        StatelessSharedBlobCacheService cacheService,
        SharedBlobCacheWarmingService cacheWarmingService,
        TelemetryProvider telemetryProvider,
        FeatureService featureService
    ) {
        this.clusterService = clusterService;
        this.featureService = featureService;
        this.objectStoreService = objectStoreService;
        this.indicesService = indicesService;
        this.ephemeralNodeIdSupplier = ephemeralNodeIdSupplier;
        this.shardRoutingFinder = shardRouting;
        this.threadPool = threadPool;
        this.statelessCommitNotificationPublisher = new StatelessCommitNotificationPublisher(client);
        this.commitCleaner = commitCleaner;
        this.shardInactivityDuration = SHARD_INACTIVITY_DURATION_TIME_SETTING.get(settings);
        this.shardInactivityMonitorInterval = SHARD_INACTIVITY_MONITOR_INTERVAL_TIME_SETTING.get(settings);
        this.cacheWarmingService = cacheWarmingService;
        this.shardInactivityMonitor = new ShardInactivityMonitor();
        this.virtualBccUploadMaxAge = STATELESS_UPLOAD_VBCC_MAX_AGE.get(settings);
        this.gcpListenerTranslogSyncTimeout = STATELESS_GCP_LISTENER_TRANSLOG_SYNC_TIMEOUT.get(settings);
        this.scheduledUploadMonitor = new ScheduledUploadMonitor(
            threadPool,
            threadPool.generic(),
            STATELESS_UPLOAD_MONITOR_INTERVAL.get(settings)
        );
        this.bccMaxAmountOfCommits = STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.get(settings);
        final var bccUploadMaxSize = STATELESS_UPLOAD_MAX_SIZE.get(settings);
        this.bccUploadMaxSizeInBytes = bccUploadMaxSize.getBytes();
        logger.info(
            "delayed upload with [max_commits={}], [max_size={}], [max_age={}]",
            bccMaxAmountOfCommits,
            bccUploadMaxSize.getStringRep(),
            virtualBccUploadMaxAge.getStringRep()
        );
        this.bccUploadMaxIoRetries = STATELESS_UPLOAD_MAX_IO_ERROR_RETRIES.get(settings).intValue();
        this.bccUploadSlowLogThresholdMillis = STATELESS_UPLOAD_SLOW_LOG_THRESHOLD.get(settings).millis();
        this.releaseFilesAfterNotificationTimeout = STATELESS_UPLOAD_RELEASE_FILES_AFTER_NOTIFICATION_TIMEOUT.get(settings);
        this.useInternalFilesReplicatedContent = STATELESS_COMMIT_USE_INTERNAL_FILES_REPLICATED_CONTENT.get(settings);
        clusterService.getClusterSettings()
            .initializeAndWatch(STATELESS_GENERATIONAL_FILES_COMPACTION_RATIO, ratio -> this.generationalFilesCompactionRatio = ratio);
        this.cacheRegionSizeInBytes = cacheService.getRegionSize();
        this.estimatedMaxHeaderSizeInBytes = BlobCacheUtils.toIntBytes(Math.max(0L, cacheRegionSizeInBytes - bccUploadMaxSizeInBytes));
        logger.info(
            "Lucene files headers/footers replication feature is {} with max. header size of [{}] bytes",
            useInternalFilesReplicatedContent ? "enabled" : "disabled",
            estimatedMaxHeaderSizeInBytes
        );
        this.metrics = new BccUploadMetrics(telemetryProvider);
        this.bccNotificationTimeHistogram = telemetryProvider.getMeterRegistry()
            .registerLongHistogram(
                BCC_NOTIFICATION_TIME_HISTOGRAM_METRIC,
                "Histogram for time in milliseconds from sending a new-commit notification until the search tier responds (or the "
                    + "notification timeout fires for uploaded commits), broken down by whether the commit was uploaded ["
                    + NOTIFICATION_UPLOADED_ATTRIBUTE_KEY
                    + "] and, for uploaded commits, by the ["
                    + BccUploadMetrics.BCC_SIZE_ATTRIBUTE_KEY
                    + "] size bucket",
                "ms"
            );
    }

    public boolean useReplicatedRanges() {
        return useInternalFilesReplicatedContent;
    }

    private static Optional<IndexShardRoutingTable> shardRoutingTableFunction(ClusterService clusterService, ShardId shardId) {
        final ClusterState clusterState = clusterService.state();
        final ProjectId projectId = clusterState.metadata().lookupProject(shardId.getIndex()).map(ProjectMetadata::id).orElse(null);
        if (projectId == null) {
            return Optional.empty();
        }
        final var indexRoutingTable = clusterState.routingTable(projectId).index(shardId.getIndex());
        // A restore can remove a shard while its asynchronous commit work is still completing.
        return indexRoutingTable == null ? Optional.empty() : Optional.ofNullable(indexRoutingTable.shard(shardId.id()));
    }

    /**
     * A releasable backed by inc-ref and dec-ref the recovered commits with
     */
    public static class RecoveredCommitsReleasable implements Releasable {
        private final Releasable delegate;
        // Number of recovered commits wrapped by the releasable
        private final int size;

        public RecoveredCommitsReleasable(Releasable delegate, int size) {
            this.delegate = delegate;
            this.size = size;
        }

        @Override
        public void close() {
            delegate.close();
        }

        public int size() {
            return size;
        }
    }

    /**
     * Initialises the shard's commit state from the recovered BCC chain read from the object store.
     *
     * @param shardId                the shard being recovered
     * @param recoveredBcc           the latest batched compound commit recovered from the object store
     * @param otherBlobs             additional blob files found from the object store
     * @param extraReferenceConsumers consumers that each receive a {@link Releasable} which, while open, prevents deletion of all
     *                               recovered BCC blob references. The caller is responsible for closing these releasables.
     */
    public void markRecoveredBcc(
        ShardId shardId,
        BatchedCompoundCommit recoveredBcc,
        Set<BccBlob> otherBlobs,
        Iterator<Consumer<RecoveredCommitsReleasable>> extraReferenceConsumers
    ) {
        assert recoveredBcc != null;
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.markBccRecovered(recoveredBcc, otherBlobs, extraReferenceConsumers);
    }

    public void setTrackedSearchNodesPerCommitOnRelocationTarget(
        ShardId shardId,
        @Nullable Map<PrimaryTermAndGeneration, Set<String>> searchNodesPerCommit
    ) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.setTrackedSearchNodesPerCommitOnRelocationTarget(searchNodesPerCommit);
    }

    /// Installs the `uploadBoundListener` at the beginning of a primary relocation handoff, before the final flush.
    /// [#markRelocating] later completes it with the `maxGenerationToUpload` it pins.
    ///
    /// Must be called from the relocation handoff consumer, while all primary operation permits are held. This serializes
    /// relocation attempts on the shard: the permits are only released once the previous attempt's handoff outcome is
    /// known, by which point its `uploadBoundListener` has been resolved and, on failure, cleared.
    ///
    /// The caller owns `uploadBoundListener` and must fail it if the handoff is abandoned before [#markRelocating]
    /// completes it.
    ///
    /// @throws AlreadyClosedException if the shard commit state is already closed
    public void installUploadBoundListener(IndexShard shard, SubscribableListener<Long> uploadBoundListener) {
        assert assertIndexingBlocked(shard);
        getSafe(shardsCommitsStates, shard.shardId()).installUploadBoundListener(uploadBoundListener);
    }

    private boolean assertIndexingBlocked(IndexShard shard) {
        assert shard != null : "shard expected to be non-null";
        assert shard.getActiveOperationsCount() == IndexShard.OPERATIONS_BLOCKED
            : shard.shardId() + " installUploadBoundListener must be called while holding all operation permits";
        return true;
    }

    /// This method will mark the shard as relocating. It will calculate the max(minRelocatedGeneration, all pending uploads, max
    /// uploaded generation) and wait for that generation to be uploaded after which it will trigger the provided listener.
    /// Additionally, this method will then block the upload of any generations greater than that calculated generation.
    ///
    /// We have implemented this mechanism opposed to using operation permits as we must push a flush after blocking all operations. If we
    /// used operation permits, the final flush would not be able to proceed.
    ///
    /// [#installUploadBoundListener] must have been invoked before this method is called. This method resolves the upload bound
    /// listener provided to [#installUploadBoundListener] with the calculated generation. If it throws, the listener is left
    /// unresolved and the caller must fail it.
    ///
    /// This method returns an ActionListener which must be triggered when the relocation either fails or succeeds.
    public ActionListener<Void> markRelocating(ShardId shardId, long minRelocatedGeneration, ActionListener<Void> listener) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.markRelocating(minRelocatedGeneration, listener);

        return new ActionListener<>() {
            @Override
            public void onResponse(Void unused) {
                commitState.markRelocated();
            }

            @Override
            public void onFailure(Exception e) {
                commitState.markRelocationFailed();
            }
        };
    }

    /**
     * Marks the target shard as splitting.
     * Any commit uploaded while the shard is splitting will be copied to the provided target shard before completing the upload.
     * A source shard can be split into more than one target shard, so multiple targets may be copied concurrently. Each target
     * runs independently, and will call this function for itself.
     * @param sourceShardId the source shard ID. Commits uploaded from this shard will be copied to the target shard.
     * @param targetShardId the target shard ID.
     * @return a runnable that calls {@link #markSplitEnding}. This is used to handle the case where a shard relocates from and back to its
     *         original node, and a new split clashes with the original one. This ensures the split ends on the right
     *         {@link ShardCommitState}. TODO: remove when we transition to a source shard state machine.
     */
    public Runnable markSplitting(ShardId sourceShardId, ShardId targetShardId) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, sourceShardId);
        commitState.markSplitting(targetShardId);
        return () -> commitState.markSplitEnding(targetShardId, true);
    }

    /**
     * Marks the target shard as ending a split.
     * Once the target shard has reached handoff, commits from the source are guaranteed not to contain documents belonging
     * to the target, and so we can stop copying commits.
     * Also called in the case of a failure before reaching handoff.
     * @param sourceShardId the source shard ID.
     * @param targetShardId the target shard ID.
     * @param failed true if transition to handoff failed
     */
    public void markSplitEnding(ShardId sourceShardId, ShardId targetShardId, boolean failed) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, sourceShardId);
        commitState.markSplitEnding(targetShardId, failed);
    }

    public void readVirtualBatchedCompoundCommitChunk(final GetVirtualBatchedCompoundCommitChunkRequest request, final StreamOutput output)
        throws IOException {
        ShardCommitState commitState = getSafe(shardsCommitsStates, request.getShardId());
        commitState.readVirtualBatchedCompoundCommitChunk(request, output);
    }

    public long getRecoveredGeneration(ShardId shardId) {
        return getSafe(shardsCommitsStates, shardId).recoveredGeneration;
    }

    public void markCommitDeleted(ShardId shardId, long generation) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.markCommitDeleted(generation);
    }

    public Stream<? extends ShardCommitUploadStats> getShardCommitStats() {
        return shardsCommitsStates.values().stream().filter(scs -> scs.isClosed() == false);
    }

    @Override
    protected void doStart() {
        scheduledShardInactivityMonitorFuture = threadPool.scheduleWithFixedDelay(
            shardInactivityMonitor,
            shardInactivityMonitorInterval,
            threadPool.executor(ThreadPool.Names.GENERIC)
        );
        scheduledUploadMonitor.rescheduleIfNecessary();
    }

    @Override
    protected void doStop() {
        scheduledShardInactivityMonitorFuture.cancel();
        scheduledUploadMonitor.close();
    }

    @Override
    protected void doClose() throws IOException {}

    /**
     * A runnable that polls search shards that have not received indexing for a while.
     * A request is sent to search shards asking what commits are still in use by readers on the search shard.
     */
    private class ShardInactivityMonitor implements Runnable {

        @Override
        public void run() {
            if (lifecycleState() != Lifecycle.State.STARTED) {
                return;
            }
            updateCommitUseTrackingForInactiveShards(threadPool::relativeTimeInMillis);
        }
    }

    /**
     * Fetches what commits are still in-use by the set of search shards for any shard that hasn't written anything in
     * {@link #shardInactivityDuration} millis. The results are then used to update the tracking on the index node so that unused old
     * commits can be flagged for removal.
     * <p>
     * Package private for testing.
     */
    void updateCommitUseTrackingForInactiveShards(Supplier<Long> time) {
        shardsCommitsStates.forEach((shardId, commitState) -> {
            if (commitState.isClosed() == false && commitState.lastNewCommitNotificationSentTimestamp > 0) {
                long elapsed = time.get() - commitState.lastNewCommitNotificationSentTimestamp;
                if (elapsed > shardInactivityDuration.getMillis()) {
                    commitState.pollSearchShardsForInUseOldCommits();
                }
            }
        });
    }

    /**
     * A scheduled task that runs on a fixed interval to iterate through each shard to check whether its VBCC is older than
     * configured {@code virtualBccUploadMaxAge} and trigger an upload in that case.
     */
    private class ScheduledUploadMonitor extends AbstractAsyncTask {

        private ScheduledUploadMonitor(ThreadPool threadPool, Executor executor, TimeValue interval) {
            super(logger, threadPool, executor, interval, true);
        }

        @Override
        protected boolean mustReschedule() {
            return true;
        }

        @Override
        protected void runInternal() {
            shardsCommitsStates.forEach((shardId, commitState) -> {
                if (commitState.isClosed()) {
                    return;
                }
                final var virtualBcc = commitState.getCurrentVirtualBcc();
                if (virtualBcc == null) {
                    return;
                }
                long elapsed = threadPool.relativeTimeInMillis() - virtualBcc.getCreationTimeInMillis();
                if (elapsed > virtualBccUploadMaxAge.getMillis()) {
                    commitState.maybeFreezeAndUploadCurrentVirtualBcc(virtualBcc);
                }
            });
        }
    }

    /**
     * Add a global checkpoint listener. If the global checkpoint is equal to or above the global checkpoint the listener is waiting for,
     * then the listener will be notified immediately.
     *
     * @param addGlobalCheckpointListenerFunction the function to use to add the GCP listener on the index shard
     * @param triggerTranslogReplicator           the function to use to asynchronously trigger the translog replicator sync
     * @param waitingForGlobalCheckpoint          the global checkpoint the listener is waiting for
     * @param listener                            the listener
     */
    private void addGlobalCheckpointListener(
        TriConsumer<Long, GlobalCheckpointListeners.GlobalCheckpointListener, TimeValue> addGlobalCheckpointListenerFunction,
        Runnable triggerTranslogReplicator,
        final long waitingForGlobalCheckpoint,
        final ActionListener<Void> listener
    ) {
        innerAddGlobalCheckpointListener(
            addGlobalCheckpointListenerFunction,
            triggerTranslogReplicator,
            waitingForGlobalCheckpoint,
            listener,
            true
        );
    }

    private void innerAddGlobalCheckpointListener(
        TriConsumer<Long, GlobalCheckpointListeners.GlobalCheckpointListener, TimeValue> addGlobalCheckpointListenerFunction,
        Runnable triggerTranslogReplicator,
        final long waitingForGlobalCheckpoint,
        final ActionListener<Void> listener,
        final boolean retryOnTimeout
    ) {
        ActionListener.run(listener, l -> {
            // If a refresh comes in at the beginning of a last long-running bulk request that fills less than 16MB translog, then
            // the refresh will have to wait until the bulk completes (when the translog will be synced). To improve refresh
            // performance, we set a timeout (equal to the translog replicator flush interval) so that we trigger the translog sync,
            // and wait for the GCP indefinitely (since the translog uploads are retried indefinitely as well).
            addGlobalCheckpointListenerFunction.apply(waitingForGlobalCheckpoint, new GlobalCheckpointListeners.GlobalCheckpointListener() {
                @Override
                public Executor executor() {
                    return EsExecutors.DIRECT_EXECUTOR_SERVICE;
                }

                @Override
                public void accept(long globalCheckpoint, Exception e) {
                    if (globalCheckpoint != UNASSIGNED_SEQ_NO) {
                        assert waitingForGlobalCheckpoint <= globalCheckpoint
                            : "only advanced to [" + globalCheckpoint + "] while waiting for [" + waitingForGlobalCheckpoint + "]";
                        l.onResponse(null);
                    } else {
                        if (e instanceof TimeoutException) {
                            try {
                                // TODO: ideally we'd pass the checkpoint to the translog replicator sync call so it ensures seqnos up to
                                // the given one are persisted. This'd avoid the need for provoking the sync of higher seqnos unnecessarily.
                                triggerTranslogReplicator.run();
                            } catch (Exception ex) {
                                logger.debug(() -> "failed to trigger translog replicator sync", ex);
                            }
                            innerAddGlobalCheckpointListener(
                                addGlobalCheckpointListenerFunction,
                                triggerTranslogReplicator,
                                waitingForGlobalCheckpoint,
                                l,
                                false
                            );
                        } else {
                            assert e != null;
                            l.onFailure(e);
                        }
                    }
                }
            }, retryOnTimeout ? gcpListenerTranslogSyncTimeout : null);
        });
    }

    /**
     * Reads the {@code @timestamp} field value range for the additional segments in the given commit.
     * Package protected so that tests can override this to simulate legacy compound commits that lack a timestamp range.
     */
    @Nullable
    TimestampFieldValueRange readTimestampFieldValueRange(ShardCommitState commitState, StatelessCommitRef reference) {
        return commitState.readTimestampFieldValueRangeAcrossAdditionalSegments(reference);
    }

    public void onCommitCreation(StatelessCommitRef reference) {
        boolean success = false;
        try {
            var shardId = reference.getShardId();
            var generation = reference.getGeneration();

            ShardCommitState commitState = getSafe(shardsCommitsStates, reference.getShardId());
            if (commitState.recoveredGeneration == generation) {
                logger.debug("{} skipping upload of recovered commit [{}]", shardId, generation);
                IOUtils.closeWhileHandlingException(reference);
                return;
            }
            if (commitState.hollowGeneration == generation) {
                logger.debug("{} skipping upload of already handled hollow commit [{}]", shardId, generation);
                IOUtils.closeWhileHandlingException(reference);
                return;
            }

            assert reference.getPrimaryTerm() == commitState.allocationPrimaryTerm;
            logger.trace(
                () -> format("%s created commit %s", shardId, new PrimaryTermAndGeneration(reference.getPrimaryTerm(), generation))
            );

            // TODO: we can also check whether we need upload before appending to avoid creating VBCC just above the cache region size

            final VirtualBatchedCompoundCommit virtualBcc;
            final Optional<IndexShardRoutingTable> shardRoutingTable = shardRoutingFinder.apply(shardId);
            // reads the timestamp field value range outside the commit state synchronized block (because this does blocking IO)
            var timestampFieldValueRange = readTimestampFieldValueRange(commitState, reference);
            synchronized (commitState) {
                // Have to check under lock before creating vbcc to ensure that the shard has not closed.
                if (commitState.isClosed()) {
                    logger.debug(
                        "{} aborting commit creation [state={}][primary term={}][generation={}]",
                        shardId,
                        commitState.state,
                        reference.getPrimaryTerm(),
                        generation
                    );
                    IOUtils.closeWhileHandlingException(reference);
                    return;
                }
                virtualBcc = commitState.appendCommit(reference, timestampFieldValueRange);
                virtualBcc.addNotifiedSearchNodeIds(
                    shardRoutingTable.map(IndexShardRoutingTable::assignedUnpromotableShards)
                        .orElse(List.of())
                        .stream()
                        .map(ShardRouting::currentNodeId)
                        .toList()
                );
            }
            success = true;

            // Fetch these values up front for consistent relative values: `virtualBcc` and `commitState` may be modified
            // later in parallel with the network request handling, or while the notification waits on the relocation upload bound.
            // `onCommitCreation` runs under the engine's flush lock, so no other commit can have been appended to `virtualBcc` yet.
            final StatelessCompoundCommit lastCompoundCommit = virtualBcc.lastCompoundCommit();
            assert lastCompoundCommit.generation() == generation : lastCompoundCommit + " vs generation " + generation;
            final long batchedCompoundCommitGeneration = virtualBcc.getPrimaryTermAndGeneration().generation();
            final PrimaryTermAndGeneration maxUploadedBccTermAndGen = commitState.getMaxUploadedBccTermAndGen();
            final long maxSeqNo;
            try {
                maxSeqNo = Long.parseLong(reference.getIndexCommit().getUserData().get(SequenceNumbers.MAX_SEQ_NO));
            } catch (IOException e) {
                assert false : e; // should never happen, none of the Lucene implementations throw this.
                throw new UncheckedIOException(e);
            }

            // Any upload bound installed after this commit was created is pinned at or above its generation, since the
            // relocation's final flush follows it. If no listener is installed, the commit can be notified right away.
            final SubscribableListener<Long> uploadBoundListener = commitState.relocationUploadBoundListener;

            // todo: ES-8431 remove commitState.isInitializingNoSearch, we only need this for relocations now.
            // It's possible that a background merge is triggered by the relocation flushes, we do not want to notify
            // the search nodes about this commit since the segments in that commit can overlap with some of the segments
            // that might be created by the new primary node and can have different contents.
            if (shardRoutingTable.isEmpty() || commitState.isInitializingNoSearch()) {
                // for initializing shards, the applied state may not yet be available in `ClusterService.state()`.
                // however, except for peer recovery, we can safely assume no search shards.
                commitState.notifyCommitNotificationSuccessListeners(generation);
            } else if (uploadBoundListener == null) {
                maybeSendNewCommitNotification(
                    commitState,
                    shardRoutingTable.get(),
                    lastCompoundCommit,
                    batchedCompoundCommitGeneration,
                    maxUploadedBccTermAndGen,
                    maxSeqNo,
                    Long.MAX_VALUE
                );
            } else {
                // Wait for the relocation upload bound before advertising this commit to search shards. Between
                // installUploadBoundListener and markRelocating the bound is not yet pinned: a merge commit created in that
                // window may end up above the generation markRelocating later pins, and would never be uploaded. Once pinned,
                // the listener is already complete and this runs immediately.
                uploadBoundListener.addListener(new ActionListener<>() {
                    @Override
                    public void onResponse(Long maxGenerationToUpload) {
                        maybeSendNewCommitNotification(
                            commitState,
                            shardRoutingTable.get(),
                            lastCompoundCommit,
                            batchedCompoundCommitGeneration,
                            maxUploadedBccTermAndGen,
                            maxSeqNo,
                            maxGenerationToUpload
                        );
                    }

                    @Override
                    public void onFailure(Exception e) {
                        // The relocation source abandoned the handoff before markRelocating, so no bound was pinned and uploads
                        // were never paused. Advertise the commit. Any future bound will include it. If the shard is closing, the
                        // global checkpoint listener will complete with an IndexShardClosedException and nothing is sent.
                        logger.info(
                            "{} relocation abandoned before the upload bound was pinned, "
                                + "sending deferred new commit notification for generation [{}]: {}",
                            shardId,
                            generation,
                            e.toString()
                        );
                        maybeSendNewCommitNotification(
                            commitState,
                            shardRoutingTable.get(),
                            lastCompoundCommit,
                            batchedCompoundCommitGeneration,
                            maxUploadedBccTermAndGen,
                            maxSeqNo,
                            Long.MAX_VALUE
                        );
                    }
                });
            }

            if (commitState.shouldUploadVirtualBcc(virtualBcc)) {
                commitState.maybeFreezeAndUploadCurrentVirtualBcc(virtualBcc);
            }

            if (reference.isHollow()) {
                assert reference.getGeneration() > commitState.hollowGeneration
                    : "New hollow generation should be higher than the existing one";
                commitState.hollowGeneration = reference.getGeneration();
            }
        } catch (Exception ex) {
            assert false : ex;
            logger.warn(Strings.format("failed to handle new commit [%s], generation [%s]", reference, reference.getGeneration()), ex);
            throw ex;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(reference);
            }
        }
    }

    private void maybeSendNewCommitNotification(
        ShardCommitState commitState,
        IndexShardRoutingTable shardRoutingTable,
        StatelessCompoundCommit lastCompoundCommit,
        long batchedCompoundCommitGeneration,
        PrimaryTermAndGeneration maxUploadedBccTermAndGen,
        long maxSeqNo,
        long maxGenerationToUpload
    ) {
        final long generation = lastCompoundCommit.generation();
        if (generation > maxGenerationToUpload) {
            commitState.notifyCommitNotificationSuccessListeners(generation);
            return;
        }

        // Non-uploaded new commit notifications should be sent after ensuring the operations are persisted. We achieve that
        // by (conservatively) waiting for the max seqno to be persisted by the translog replicator. This ensures that any searched
        // data is persisted in the object store, and that the search shards can safely update their global checkpoint to the value
        // of the local checkpoint in the commit.
        // TODO: the recipients come from the routing captured when the commit was created, so a search shard that recovers
        // from an older commit after that capture misses this notification until the next one.
        // See https://github.com/elastic/elasticsearch/issues/150492#issuecomment-5611224118
        addGlobalCheckpointListener(
            commitState.addGlobalCheckpointListenerFunction,
            commitState.triggerTranslogReplicator,
            maxSeqNo,
            ActionListener.wrap(
                ignored -> commitState.sendNewCommitNotification(
                    shardRoutingTable,
                    lastCompoundCommit,
                    batchedCompoundCommitGeneration,
                    maxUploadedBccTermAndGen
                ),
                ex -> {
                    if (ex instanceof IndexShardClosedException) {
                        // The shard was closed while waiting for the GCP. We can safely ignore this exception.
                        logger.trace(
                            () -> "shard closed while waiting for GCP to send new commit notification for " + lastCompoundCommit,
                            ex
                        );
                    } else {
                        assert false : ex;
                        logger.warn(
                            "unexpected exception while waiting for GCP to send new commit notification for " + lastCompoundCommit,
                            ex
                        );
                    }
                }
            )
        );
    }

    // VBCC uploads are retried indefinitely unless the shard has been closed or it has experienced too many IO errors
    private class UploadRetryDecider implements Predicate<Exception> {
        final ShardCommitState commitState;
        int localIOExceptions = 0;

        UploadRetryDecider(ShardCommitState commitState) {
            this.commitState = commitState;
        }

        public boolean test(Exception e) {
            if (commitState.isClosed()) {
                return false;
            }

            if (e instanceof ObjectStoreService.LocalIOException) {
                localIOExceptions++;
            }

            return localIOExceptions < bccUploadMaxIoRetries;
        }
    }

    private void createAndRunCommitUpload(
        ShardCommitState commitState,
        VirtualBatchedCompoundCommit virtualBcc,
        ShardCommitState.BlobReference blobReference
    ) {
        logger.debug(
            () -> Strings.format(
                "%s uploading batch compound commit %s: %s",
                virtualBcc.getShardId(),
                virtualBcc.getPrimaryTermAndGeneration(),
                virtualBcc.getPendingCompoundCommits().stream().map(pc -> pc.getCommitReference().getSegmentsFileName()).toList()
            )
        );
        // The CommitUpload listener is called after releasing the reference to the Lucene commit,
        // it's possible that due to a slow upload the commit is deleted in the meanwhile, therefore
        // we should acquire a reference to avoid deleting the commit before notifying the unpromotable shards.
        // todo: reevaluate this.
        blobReference.incRef();
        var bccUpload = new BatchedCompoundCommitUploadTask(
            threadPool,
            cacheWarmingService,
            objectStoreService,
            new UploadRetryDecider(commitState),
            commitState::pauseUpload,
            commitState::runUploadWhenCommitIsReady,
            virtualBcc,
            TimeValue.timeValueMillis(50),
            newUploadTaskListener(commitState, virtualBcc, blobReference)
        );
        metrics.recordBccUpload(
            virtualBcc.getTotalSizeInBytes(),
            virtualBcc.headersSizeInBytes(),
            virtualBcc.replicatedContentSizeInBytes(),
            virtualBcc.copiedGenerationalFilesSizeInBytes(),
            virtualBcc.size(),
            threadPool.relativeTimeInMillis() - virtualBcc.getCreationTimeInMillis(),
            Iterators.map(
                virtualBcc.getPendingCompoundCommits().iterator(),
                pc -> pc.getStatelessCompoundCommit().getTimestampFieldValueRange()
            )
        );
        bccUpload.run();
    }

    ActionListener<BccUploadResult> newUploadTaskListener(
        ShardCommitState commitState,
        VirtualBatchedCompoundCommit virtualBcc,
        ShardCommitState.BlobReference blobReference
    ) {
        // The VBCC must remain open while we wait for the search tier to acknowledge the new-uploaded-commit notification: as long as it
        // is open, search nodes can still fetch chunks of the just-uploaded files directly from the indexing node. On the success path,
        // afterCopies calls scheduleNotificationCleanup to register a once-guarded cleanup so the VBCC stays reachable until the
        // notification completes or the timeout fires. The blob reference is released in afterCopies (once upload+copies are done).
        // On the failure path the cleanup is a simple immediate close with no deferral.
        return new ActionListener<>() {
            @Override
            public void onResponse(BccUploadResult uploadResult) {
                maybeLogSlowBccUpload(virtualBcc, uploadResult);
                metrics.recordBccUploadCompleted(virtualBcc.getTotalSizeInBytes(), uploadResult);
                final BatchedCompoundCommit uploadedBcc = uploadResult.batchedCompoundCommit();
                logger.debug(
                    "{} uploaded BCC [{}] (last cc generation [{}]), marking as uploaded",
                    virtualBcc.getShardId(),
                    virtualBcc.getPrimaryTermAndGeneration().generation(),
                    uploadedBcc.lastCompoundCommit().generation()
                );
                try {
                    // Use the largest translog release file from all CCs to release translog files for cleaning.
                    // markBccUploaded fires the local-upload generation listeners, allowing the next upload to
                    // start immediately without waiting for copies to split targets to complete.
                    commitState.markBccUploaded(
                        uploadedBcc,
                        virtualBcc.getLastPendingCompoundCommit().getCommitReference().getTranslogReleaseEndFile()
                    );
                } catch (Exception e) {
                    // TODO: we should assert false here once we fix ES-8336
                    logger.warn(
                        () -> format(
                            "%s failed to mark BCC [%s] as uploaded",
                            virtualBcc.getShardId(),
                            virtualBcc.getPrimaryTermAndGeneration().generation()
                        ),
                        e
                    );
                    cleanup(false);
                    return;
                }
                // Copies to split targets and search-node notification are dispatched after markBccUploaded
                // so that the next upload can start concurrently. Both are still gated on copy completion
                // from the outside world's perspective: the fully-uploaded generation listeners (used for
                // flush) and sendNewUploadedCommitNotification fire only after copies finish.
                // We use the upload thread pool rather than the copy pool to avoid depleting it, since this
                // is conceptually upload work spread across multiple locations. (ES-12456)
                final long ccGeneration = uploadedBcc.lastCompoundCommit().generation();
                final Set<ShardId> splitTargets = commitState.getSplitTargets();
                if (splitTargets.isEmpty()) {
                    afterCopies(commitState, blobReference, uploadedBcc, ccGeneration);
                } else {
                    // Acquire a permit so that objectStoreService.doClose() waits for in-flight copies before
                    // closing the blob store, mirroring the implicit drain the old synchronous copy code provided.
                    final Releasable copyPermit;
                    try {
                        copyPermit = objectStoreService.acquireCopyPermit();
                    } catch (Exception e) {
                        // Service is already shutting down; treat the same as a closed shard.
                        cleanup(true);
                        return;
                    }
                    // Serialise copies via a per-shard single-slot runner so that
                    // fireUploadedGenerationListeners is always called in generation order.
                    // (ES-12456)
                    logger.debug(
                        "{} enqueueing copy of BCC [{}] (last cc generation [{}]) to split targets {}",
                        virtualBcc.getShardId(),
                        virtualBcc.getPrimaryTermAndGeneration().generation(),
                        ccGeneration,
                        splitTargets
                    );
                    commitState.splitTargetCopyExecutor.execute(() -> {
                        try {
                            for (ShardId targetShardId : splitTargets) {
                                long retryDelayMs = 10L;
                                while (commitState.isClosed() == false) {
                                    try {
                                        objectStoreService.copyCommit(virtualBcc, targetShardId);
                                        logger.debug(
                                            "{} copied BCC [{}] (last cc generation [{}]) to split target [{}]",
                                            virtualBcc.getShardId(),
                                            virtualBcc.getPrimaryTermAndGeneration().generation(),
                                            ccGeneration,
                                            targetShardId
                                        );
                                        break;
                                    } catch (Exception e) {
                                        if (commitState.isClosed()) {
                                            cleanup(true);
                                            return;
                                        }
                                        final long delayMs = retryDelayMs;
                                        logger.warn(
                                            () -> format(
                                                "%s failed to copy commit [%s] to split target [%s], retrying in [%s]",
                                                virtualBcc.getShardId(),
                                                virtualBcc.getPrimaryTermAndGeneration().generation(),
                                                targetShardId,
                                                TimeValue.timeValueMillis(delayMs)
                                            ),
                                            e
                                        );
                                        try {
                                            Thread.sleep(delayMs);
                                        } catch (InterruptedException ie) {
                                            Thread.currentThread().interrupt();
                                        }
                                        retryDelayMs = Math.min(30_000L, retryDelayMs * 2);
                                    }
                                }
                                if (commitState.isClosed()) {
                                    cleanup(true);
                                    return;
                                }
                            }
                            afterCopies(commitState, blobReference, uploadedBcc, ccGeneration);
                        } finally {
                            copyPermit.close();
                        }
                    });
                }
            }

            private void afterCopies(
                ShardCommitState commitState,
                ShardCommitState.BlobReference blobReference,
                BatchedCompoundCommit uploadedBcc,
                long ccGeneration
            ) {
                final long gen = virtualBcc.getPrimaryTermAndGeneration().generation();
                Releasable cleanup = null;
                try {
                    // Schedule the once-guarded notification cleanup before firing generation listeners. Listeners may trigger
                    // closeShard(); registering the cleanup first ensures close() finds and drains the VBCC rather than leaking it.
                    final long notificationSentAt = threadPool.relativeTimeInMillis();
                    final long bccBlobLength = uploadedBcc.calculateBccBlobLength();
                    cleanup = commitState.scheduleNotificationCleanup(
                        gen,
                        () -> bccNotificationTimeHistogram.record(
                            threadPool.relativeTimeInMillis() - notificationSentAt,
                            Map.of(
                                NOTIFICATION_UPLOADED_ATTRIBUTE_KEY,
                                true,
                                BccUploadMetrics.BCC_SIZE_ATTRIBUTE_KEY,
                                BccUploadMetrics.bccSizeBucket(bccBlobLength)
                            )
                        )
                    );
                    if (commitState.isClosed()) {
                        return;
                    }
                    logger.debug(
                        "{} firing fully-uploaded generation listeners for BCC [{}] up to cc generation [{}]",
                        virtualBcc.getShardId(),
                        gen,
                        ccGeneration
                    );
                    commitState.fireUploadedGenerationListeners(ccGeneration);
                    commitState.sendNewUploadedCommitNotification(blobReference, uploadedBcc, cleanup);
                    cleanup = null;
                } catch (Exception e) {
                    // TODO: we should assert false here once we fix ES-8336
                    logger.warn(() -> format("%s failed to send new uploaded BCC [%s] notification", virtualBcc.getShardId(), gen), e);
                } finally {
                    Releasables.close(cleanup);
                    blobReference.decRef();
                }
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    assert assertClosedOrRejectionFailure(e);
                    ShardCommitState.State state = commitState.state;
                    if (commitState.isClosed()) {
                        logger.debug(
                            () -> format(
                                "%s failed to upload BCC [%s] to object store because shard has invalid state %s",
                                virtualBcc.getShardId(),
                                virtualBcc.getPrimaryTermAndGeneration().generation(),
                                state
                            ),
                            e
                        );
                    } else if (e instanceof ObjectStoreService.LocalIOException) {
                        failShard(
                            commitState.shardId,
                            virtualBcc.getPrimaryTermAndGeneration().generation(),
                            (ObjectStoreService.LocalIOException) e
                        );
                    } else {
                        logger.warn(
                            () -> format(
                                "%s failed to upload BCC [%s] to object store for unexpected reason",
                                virtualBcc.getShardId(),
                                virtualBcc.getPrimaryTermAndGeneration().generation()
                            ),
                            e
                        );
                    }
                } finally {
                    // Upload failed: the VBCC never made it to recentlyUploadedVbccs so close it directly.
                    cleanup(false);
                }
            }

            private boolean assertClosedOrRejectionFailure(final Exception e) {
                final var closed = commitState.isClosed();
                assert closed
                    || e instanceof ObjectStoreService.LocalIOException
                    || e instanceof EsRejectedExecutionException
                    || e instanceof IndexNotFoundException
                    || e instanceof ShardNotFoundException : closed + " vs " + e;
                return true;
            }

            private void cleanup(boolean published) {
                final long gen = virtualBcc.primaryTermAndGeneration().generation();
                VirtualBatchedCompoundCommit vbcc = commitState.recentlyUploadedVbccs.remove(gen);
                if (vbcc != null) {
                    assert published;
                    IOUtils.closeWhileHandlingException(vbcc);
                } else if (published == false) {
                    IOUtils.closeWhileHandlingException(virtualBcc);
                }
                blobReference.decRef();
            }
        };
    }

    private void maybeLogSlowBccUpload(VirtualBatchedCompoundCommit virtualBcc, BccUploadResult uploadResult) {
        if (bccUploadSlowLogThresholdMillis <= 0 || uploadResult.totalUploadTimeMs() < bccUploadSlowLogThresholdMillis) {
            return;
        }
        // the total time spans every attempt and the delays between them, the other fields describe the successful attempt
        final var timing = uploadResult.timing();
        final var message = new ESLogMessage(
            "{} batched compound commit [{}] upload took [{}]ms over [{}] attempt(s): {}",
            virtualBcc.getShardId(),
            virtualBcc.getPrimaryTermAndGeneration().generation(),
            uploadResult.totalUploadTimeMs(),
            timing.attempt(),
            timing.toLogString()
        ).field("elasticsearch.primary.bcc_upload_time", uploadResult.totalUploadTimeMs())
            .field("elasticsearch.primary.bcc_upload_attempts", timing.attempt())
            .field("elasticsearch.primary.bcc_generation_queue_time", timing.generationQueueWaitMs())
            .field("elasticsearch.primary.bcc_object_store_queue_time", timing.objectStoreQueueWaitMs())
            .field("elasticsearch.primary.bcc_upload_throughput_mib_per_sec", timing.uploadThroughputMiBPerSec());
        logger.info(message);
    }

    void failShard(ShardId shardId, long generation, ObjectStoreService.LocalIOException error) {
        final var indexService = indicesService.indexService(shardId.getIndex());
        if (indexService == null) {
            logger.info(format("%s index not found, cannot fail BCC [%s] for IO error", shardId, generation), error);
            return;
        }
        IndexShard shard = indexService.getShard(shardId.id());
        shard.failShard(format("%s failed to upload BCC [%s] due to IO error", shardId, generation), error);
    }

    public boolean hasBccUploadInProgress(ShardId shardId) {
        try {
            ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
            // either pending or recent uploads should be considered in progress for the disk controller - we cannot free the files yet.
            return commitState.pendingUploadBccGenerations.isEmpty() == false || commitState.recentlyUploadedVbccs.isEmpty() == false;
        } catch (AlreadyClosedException ace) {
            return false;
        }
    }

    public void register(
        ShardId shardId,
        long primaryTerm,
        BooleanSupplier inititalizingNoSearchSupplier,
        Supplier<MappingLookup> mappingLookupSupplier,
        TriConsumer<Long, GlobalCheckpointListeners.GlobalCheckpointListener, TimeValue> addGlobalCheckpointListenerFunction,
        Runnable triggerTranslogReplicator
    ) {
        ShardCommitState existing = shardsCommitsStates.put(
            shardId,
            createShardCommitState(
                shardId,
                primaryTerm,
                inititalizingNoSearchSupplier,
                mappingLookupSupplier,
                addGlobalCheckpointListenerFunction,
                triggerTranslogReplicator
            )
        );
        assert existing == null : shardId + " already registered";
    }

    protected ShardCommitState createShardCommitState(
        ShardId shardId,
        long primaryTerm,
        BooleanSupplier inititalizingNoSearchSupplier,
        Supplier<MappingLookup> mappingLookupSupplier,
        TriConsumer<Long, GlobalCheckpointListeners.GlobalCheckpointListener, TimeValue> addGlobalCheckpointListenerFunction,
        Runnable triggerTranslogReplicator
    ) {
        return new ShardCommitState(
            shardId,
            primaryTerm,
            inititalizingNoSearchSupplier,
            mappingLookupSupplier,
            addGlobalCheckpointListenerFunction,
            triggerTranslogReplicator
        );
    }

    /**
     * Returns the hook installed on the upload stream of the VBCCs created by this service.
     */
    protected VirtualBatchedCompoundCommit.UploadStreamHook uploadStreamHook() {
        return VirtualBatchedCompoundCommit.UploadStreamHook.NOOP;
    }

    /// Returns the policy deciding which generational files a new VBCC copies forward from previously uploaded blobs.
    ///
    /// Generational files are referenced from the older blobs storing them only once every node of the cluster tracks them in the blob
    /// storing them (see [StatelessFeatures#GENERATIONAL_FILES_IN_MULTIPLE_BCCS]). Until then all of them are copied, as older nodes
    /// expect the generational files of a commit to be stored in the blob they recover.
    ///
    /// @param blobLengths resolves the length in bytes of an uploaded blob of the shard, or
    ///                    [CompactingGenerationalFilesCopyPolicy#UNKNOWN_BLOB_LENGTH] if it is not known
    protected GenerationalFilesCopyPolicy generationalFilesCopyPolicy(ToLongFunction<PrimaryTermAndGeneration> blobLengths) {
        if (featureService.clusterHasFeature(clusterService.state(), StatelessFeatures.GENERATIONAL_FILES_IN_MULTIPLE_BCCS) == false) {
            return GenerationalFilesCopyPolicy.COPY_ALL;
        }
        return new CompactingGenerationalFilesCopyPolicy(generationalFilesCompactionRatio, blobLengths);
    }

    public void markIndexDeleting(List<ShardId> shardIds) {
        shardIds.forEach(shardId -> {
            ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
            commitState.markIndexDeleting();
        });
    }

    public void closeShard(ShardId shardId) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.close();
    }

    public boolean isShardClosed(ShardId shardId) {
        return getSafe(shardsCommitsStates, shardId).isClosed();
    }

    public boolean isShardDeletingIndex(ShardId shardId) {
        return getSafe(shardsCommitsStates, shardId).isDeletingIndex();
    }

    public void unregister(ShardId shardId) {
        ShardCommitState removed = shardsCommitsStates.remove(shardId);
        assert removed != null : shardId + " not registered";
        assert removed.isClosed();
        removed.unregistered();
        // We don't need to track pending deletes after this as we expect any relocation to be completed before unregistering.
        // We also don't expect any more calls to commitCleaner.deleteCommit() for this shardId past this unless it's re-registered.
        commitCleaner.clearPendingDeletesTracker(shardId);
    }

    /**
     * Marks the {@link ShardCommitState} as deleted, which will delete associated blobs upon the forthcoming {@link #unregister(ShardId)}.
     * @param shardId the shard to mark as deleted
     */
    public void delete(ShardId shardId) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.delete();
    }

    public void onGenerationalFileDeletion(ShardId shardId, String filename) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.onGenerationalFileDeletion(filename);
    }

    public void addListenerForUploadedGeneration(ShardId shardId, long generation, ActionListener<Void> listener) {
        requireNonNull(listener, "listener cannot be null");
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.addListenerForUploadedGeneration(generation, listener);
    }

    public void ensureMaxGenerationToUploadForFlush(ShardId shardId, long generation) {
        final ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.ensureMaxGenerationToUploadForFlush(generation);
    }

    public long getMaxPendingOrUploadedGeneration(ShardId shardId) {
        final ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        return commitState.getMaxPendingOrUploadedGeneration();
    }

    // visible for testing
    public long getMaxGenerationToUpload(ShardId shardId) {
        final ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        return commitState.maxGenerationToUpload;
    }

    // visible for testing
    public boolean relocationUploadBoundIsInstalled(ShardId shardId) {
        final ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        return commitState.relocationUploadBoundListener != null;
    }

    /**
     * Returns a 'snapshot' of the current blob locations. Concurrent changes to the shard commit states may not be
     * reflected in the returned Map.
     */
    public Map<String, BlobLocation> getBlobLocations(ShardId shardId) {
        final ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        return commitState.blobLocations.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().blobLocation()));
    }

    // Visible for testing
    public VirtualBatchedCompoundCommit getCurrentVirtualBcc(ShardId shardId) {
        final ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        return commitState.getCurrentVirtualBcc();
    }

    /**
     * @param uploadedBcc            the BCC that was uploaded
     * @param blobFileRanges         the individual files and blob file ranges that are still necessary to be able to access, including
     *                               being held by open readers or being part of a commit that is not yet deleted by lucene.
     *                               Always includes all files from the new commit.
     * @param translogReleaseEndFile the translog files before this one can be decref'ed for the shard after the BCC is uploaded. Set to -1
     *                               to make this ineffective.
     */
    public record UploadedBccInfo(
        BatchedCompoundCommit uploadedBcc,
        Map<String, BlobFileRanges> blobFileRanges,
        long translogReleaseEndFile
    ) {}

    public void addConsumerForNewUploadedBcc(ShardId shardId, Consumer<UploadedBccInfo> listener) {
        requireNonNull(listener, "listener cannot be null");
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.addConsumerForNewUploadedBcc(listener);
    }

    // Visible for testing
    Set<String> getFilesWithBlobLocations(ShardId shardId) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        return commitState.blobLocations.keySet();
    }

    @Nullable
    public BlobLocation getBlobLocation(ShardId shardId, String fileName) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        var commitAndBlobLocation = commitState.blobLocations.get(fileName);
        if (commitAndBlobLocation != null) {
            return commitAndBlobLocation.blobLocation;
        }
        return null;
    }

    /**
     * Returns all still-tracked blob files that have been uploaded with generation at or below {@code maxUploadedGeneration},
     * including blobs pending async deletion. Blobs created after relocation started are never uploaded
     * ({@link ShardCommitState#pauseUpload}) and can be excluded by the caller passing the latest uploaded BCC generation.
     */
    public Set<BccBlob> getTrackedUploadedBccBlobsUpTo(ShardId shardId, long maxUploadedGeneration) {
        Set<BccBlob> bccBlobs = new HashSet<>();
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        // The order of loops is the reverse of BlobReference#closeInternal to avoid missing pending deletes.
        for (var primaryTermAndGeneration : commitState.primaryTermAndGenToBlobReference.keySet()) {
            if (primaryTermAndGeneration.generation() > maxUploadedGeneration) {
                continue;
            }
            bccBlobs.add(new BccBlob(primaryTermAndGeneration));
        }
        // We also need to include all blobs pending deletion as they are deleted asynchronously.
        for (var staleCompoundCommit : commitCleaner.getPendingDeletes(shardId)) {
            if (staleCompoundCommit.primaryTermAndGeneration().generation() > maxUploadedGeneration) {
                continue;
            }
            bccBlobs.add(new BccBlob(staleCompoundCommit.primaryTermAndGeneration()));
        }
        return bccBlobs;
    }

    // Package private for testing only
    StatelessCommitCleaner getCommitCleaner() {
        return commitCleaner;
    }

    public record RecoveryInfoFromSource(
        @Nullable SourceBlobsInfo sourceBlobsInfo,
        Set<BccBlob> lastCommitBlobs,
        boolean lastCommitIsHollow,
        boolean hasRecentIdLookup,
        @Nullable HollowShardRecoveryState hollowRecoveryState
    ) {}

    public record SourceBlobsInfo(BccBlob latestBccBlob, long latestBlobFileLength, Set<BccBlob> otherBlobs) {}

    public @Nullable RecoveryInfoFromSource getRecoveryInfoFromSourceEntry(ShardId shardId) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        return commitState.recoveryInfoFromSource;
    }

    public void clearRecoveryInfoFromSourceEntry(ShardId shardId) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.recoveryInfoFromSource = null;
    }

    public void putRecoveryInfoFromSourceEntry(ShardId shardId, RecoveryInfoFromSource recoveryInfoFromSource) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        commitState.recoveryInfoFromSource = recoveryInfoFromSource;
    }

    @Nullable
    public BatchedCompoundCommit getLatestUploadedBcc(ShardId shardId) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        return commitState.latestUploadedBcc;
    }

    // Visible for testing
    Set<String> getAllSearchNodesRetainingCommitsForShard(ShardId shardId) {
        ShardCommitState commitState = getSafe(shardsCommitsStates, shardId);
        return commitState.getAllSearchNodesRetainingCommits();
    }

    // Visible for testing
    String describeBlobRetention(ShardId shardId) {
        return getSafe(shardsCommitsStates, shardId).describeBlobRetention();
    }

    /**
     * Returns the {@link ShardCommitState} for the given {@link ShardId}. Throws an exception if there is no commit state found, meaning
     * that the shard is closed.
     *
     * Visible for testing.
     */
    static ShardCommitState getSafe(ConcurrentHashMap<ShardId, ShardCommitState> map, ShardId shardId) {
        final ShardCommitState commitState = map.get(shardId);
        if (commitState == null) {
            throw new AlreadyClosedException("shard [" + shardId + "] has already been closed");
        }
        return commitState;
    }

    // Visible for testing.
    ShardCommitState getSafe(ShardId shardId) {
        return getSafe(shardsCommitsStates, shardId);
    }

    class ShardCommitState implements IndexEngineLocalReaderListener, CommitBCCResolver, ShardCommitUploadStats {
        private static final long EMPTY_GENERATION_NOTIFIED_SENTINEL = -1;

        private enum State {
            RUNNING,
            RELOCATING,
            CLOSED
        }

        private final ShardId shardId;
        private final long allocationPrimaryTerm;
        private final BooleanSupplier inititalizingNoSearchSupplier;
        private final Supplier<MappingLookup> mappingLookupSupplier;
        private final TriConsumer<Long, GlobalCheckpointListeners.GlobalCheckpointListener, TimeValue> addGlobalCheckpointListenerFunction;
        private final Runnable triggerTranslogReplicator;

        // The following three fields represent the state of a batched compound commit can have in its lifecycle.
        // 1. currentVirtualBcc - A BCC starts its lifecycle from here. It is used to append new CCs. The field itself begins from null,
        // gets assigned at commit appending time, and gets resets back to null again by freeze, then starts over. Mutating this field
        // MUST be performed with synchronization.
        // 2. pendingUploadBccGenerations - When the current VBCC is frozen, it is added to the pending list for upload. This is a map of
        // VBCC generation to VBCC to keep track of the VBCCs that are pending to upload. The VBCCs are also used to serve data fetching
        // request from search nodes. A VBCC is removed from this list once it is uploaded.
        // 3. latestUploadedBcc - This field tracks highest generation BCC ever uploaded. It is updated with the VBCC that just gets
        // uploaded which is then removed from pendingUploadBccGenerations.
        // 4. recentlyUploadedVbccs - After a VBCC is uploaded and removed from pendingUploadBccGenerations, it is placed here for
        // chunk-fetch lookup. The put and the isClosed() check are both inside the same synchronized block as closeAndGetListeners(),
        // so close() either drains the VBCC from this map or handleUploadedBcc closes it directly; there is no gap. A once-guarded
        // cleanup is scheduled in afterCopies; when it fires (response, timeout, or close()), it atomically removes and closes the VBCC.
        // This ensures search nodes can still fetch VBCC chunks from the indexing node during the notification window. See
        // scheduleNotificationCleanup and STATELESS_UPLOAD_RELEASE_FILES_AFTER_NOTIFICATION_TIMEOUT.
        private volatile VirtualBatchedCompoundCommit currentVirtualBcc = null;
        // Whether currentVirtualBcc copies all generational files of its commits, so that no node recovering one of them references an
        // older blob through generational files. Mutated together with currentVirtualBcc, under the same synchronization.
        private boolean currentVirtualBccCopiesAllGenerationalFiles = false;
        private final Map<Long, PendingUploadVirtualBatchCompoundCommit> pendingUploadBccGenerations = new ConcurrentHashMap<>();
        // Tracks the time when the oldest pending upload commit was submitted for upload.
        // We use this to apply backpressure when there is too much upload work.
        private volatile Long oldestCommitUploadStartTime = null;
        private final Map<Long, VirtualBatchedCompoundCommit> recentlyUploadedVbccs = new ConcurrentHashMap<>();
        private volatile BatchedCompoundCommit latestUploadedBcc = null;
        // NOTE When moving a VBCC through its lifecycle, we must update it first in the new state before remove it from the old state.
        // That is, we must first add it to the `pendingUploadBccGenerations` before un-assigning it from `currentVirtualBcc`,
        // and we must set it to `latestUploadedBcc` before removing it from `pendingUploadBccGenerations`. This is to ensure the VBCC
        // is visible to the outside of the world throughout its lifecycle. See `maybeFreezeAndUploadCurrentVirtualBcc` and
        // `handleUploadedBcc`.
        // The order must be reversed when reading a BCC based on its generation, i.e. we must first check `currentVirtualBcc`,
        // then `pendingUploadBccGenerations` and lastly `latestUploadedBcc`, to have full coverage _without_ using synchronization.

        /**
         * References on the Lucene commits acquired on the engines and maintained across engine resets.
         */
        private final ShardLocalCommitsTracker shardLocalCommitsTracker;

        /**
         * Listeners notified when the local BCC upload completes. Used internally for upload sequencing
         * (so the next upload can start as soon as the previous local upload finishes, without waiting
         * for copies to split targets). See {@link #addListenerForLocalUploadedGeneration}.
         */
        private List<Tuple<Long, ActionListener<Void>>> localUploadedGenerationListeners = null;
        /**
         * Listeners notified when the BCC is fully uploaded, including copies to any split targets.
         * This is the externally-visible "uploaded" event. See {@link #addListenerForUploadedGeneration}.
         */
        private List<Tuple<Long, ActionListener<Void>>> generationListeners = null;
        /**
         * The highest CC generation for which the upload is fully complete (local upload + copies to
         * split targets). Updated by {@link #fireUploadedGenerationListeners}.
         */
        private long latestFullyUploadedCcGeneration = -1L;
        private List<Consumer<UploadedBccInfo>> uploadedBccConsumers = null;
        private volatile long recoveredGeneration = -1;
        private volatile long recoveredPrimaryTerm = -1;
        private volatile String recoveredNodeEphemeralId;
        private volatile long recoveredTranslogStartFile;

        // Used to prevent duplicated commits when unhollowing shards
        private volatile long hollowGeneration = -1;

        /**
         * The highest generation number that we have received from an uploaded commit notification response from search shards.
         */
        private final AtomicLong uploadedGenerationNotified = new AtomicLong(EMPTY_GENERATION_NOTIFIED_SENTINEL);
        private volatile long maxGenerationToUpload = Long.MAX_VALUE;
        /// The upload bound listener of the relocation handoff in progress, or `null` if there is none.
        /// It is installed by [StatelessCommitService#installUploadBoundListener] before the final flush. [#markRelocating]
        /// completes it with the `maxGenerationToUpload` it pins.
        ///
        /// It is cleared when the relocation source fails it, or when [#markRelocationFailed] moves the shard back to
        /// [State#RUNNING]. A successful relocation leaves it in place, since the shard is closed.
        @Nullable
        private volatile SubscribableListener<Long> relocationUploadBoundListener;
        // Does not need to be volatile because it uses reads/writes of state for visibility
        private boolean relocated = false;
        private volatile State state = State.RUNNING;
        private volatile boolean isDeletingIndex;
        private volatile boolean isDeleted;
        // Stale BlobReference instances whose deletion is deferred while the shard is relocating. On relocation failure the
        // deferred deletions are reprocessed; on success they are discarded because the new primary takes over.
        private final AtomicReference<List<BlobReference>> deferredStaleBlobDeletions = new AtomicReference<>(null);
        // map BCC generations to BCC blob instances
        private final Map<PrimaryTermAndGeneration, BlobReference> primaryTermAndGenToBlobReference = new ConcurrentHashMap<>();

        // maps file names to their (maybe future) compound commit blob & blob location
        private final Map<String, CommitAndBlobLocation> blobLocations = new ConcurrentHashMap<>();
        private volatile long lastNewCommitNotificationSentTimestamp = -1;
        // Map commits to BCCs
        private final Map<PrimaryTermAndGeneration, CommitReferencesInfo> commitReferencesInfos = new ConcurrentHashMap<>();

        // This map is supposed be passed via `markBccRecovered`, but it's not possible to do, so it's set here directly
        // by `TransportStatelessPrimaryRelocationAction#handlePrimaryContextHandoff` before we start recovering a shard
        // on the target node
        @Nullable
        private Map<PrimaryTermAndGeneration, Set<String>> trackedSearchNodesPerCommitOnRelocationTarget = null;

        // This field is used to pass recovery info received from the source during peer recovery from
        // TransportStatelessPrimaryRelocationAction. It is a workaround to avoid modifying the IndexShard#preRecovery code.
        @Nullable
        private volatile RecoveryInfoFromSource recoveryInfoFromSource = null;

        // This field is only accessed by appendCommit which is called within a lock ensuring this variable visibility.
        private Set<PrimaryTermAndGeneration> previousReferencedBccs = null;

        private final Set<ShardId> copyTargets = ConcurrentHashMap.newKeySet();
        /**
         * Serialises copies to split targets (one at a time, in submission order) so that
         * {@link #fireUploadedGenerationListeners} is always called in generation order.
         */
        private final Executor splitTargetCopyExecutor;

        // Visible for testing
        ShardCommitState(
            ShardId shardId,
            long allocationPrimaryTerm,
            BooleanSupplier inititalizingNoSearchSupplier,
            Supplier<MappingLookup> mappingLookupSupplier,
            TriConsumer<Long, GlobalCheckpointListeners.GlobalCheckpointListener, TimeValue> addGlobalCheckpointListenerFunction,
            Runnable triggerTranslogReplicator
        ) {
            this.shardId = shardId;
            this.splitTargetCopyExecutor = new ThrottledTaskRunner(
                "copy-to-split-targets[" + shardId + "]",
                1,
                threadPool.executor(StatelessThreadPools.SHARD_WRITE_THREAD_POOL)
            ).asExecutor();
            this.allocationPrimaryTerm = allocationPrimaryTerm;
            this.inititalizingNoSearchSupplier = inititalizingNoSearchSupplier;
            this.mappingLookupSupplier = mappingLookupSupplier;
            this.addGlobalCheckpointListenerFunction = addGlobalCheckpointListenerFunction;
            this.triggerTranslogReplicator = triggerTranslogReplicator;
            this.shardLocalCommitsTracker = new ShardLocalCommitsTracker(new ShardLocalReadersTracker(this), new ShardLocalCommitsRefs());
        }

        /**
         * Returns whether to skip uploading the commit file with the specified generation.
         *
         * When a shard is in the process of relocating, we change the state to {@link State#RELOCATING} and set a max
         * generation to attempt to upload: we won't do further writes/uploads beyond that max generation.
         */
        private boolean pauseUpload(long uploadGeneration) {
            return state != StatelessCommitService.ShardCommitState.State.RUNNING && uploadGeneration > maxGenerationToUpload;
        }

        private boolean isClosed() {
            return state == State.CLOSED;
        }

        private boolean isRelocating() {
            return state == State.RELOCATING;
        }

        public ShardLocalCommitsTracker shardLocalCommitsTracker() {
            return shardLocalCommitsTracker;
        }

        /**
         * Check if the shard is still in an initializing state according to the last applied state on the shard that cannot have search
         * shards
         */
        private boolean isInitializingNoSearch() {
            return inititalizingNoSearchSupplier.getAsBoolean();
        }

        private void markBccRecovered(
            BatchedCompoundCommit recoveredBcc,
            Set<BccBlob> otherBlobs,
            Iterator<Consumer<RecoveredCommitsReleasable>> extraReferenceConsumers
        ) {
            assert recoveredBcc != null;
            assert otherBlobs != null;
            assert primaryTermAndGenToBlobReference.isEmpty() : primaryTermAndGenToBlobReference;
            assert blobLocations.isEmpty() : blobLocations;

            final var recoveredCommit = recoveredBcc.lastCompoundCommit();
            Map<PrimaryTermAndGeneration, Map<String, BlobLocation>> referencedBlobs = new HashMap<>();
            final var bccStoredFiles = recoveredBcc.getAllInternalFiles();
            // It's possible that the recovered commit uses files from a different commit stored
            // in the same BCC, hence we need to ensure that those are also present in the recovered BCC BlobReference
            final var recoveredBCCFilesUsedByRecoveredCommit = new HashSet<String>();
            for (Map.Entry<String, BlobLocation> referencedBlob : recoveredCommit.commitFiles().entrySet()) {
                // The recoveredCommit may contain non-internal files that belong to the same BCC,
                // that's why we consider all the BCC internal files when we check if we need to
                // create an BlobReference for a commit file that is stored in a different BCC
                if (bccStoredFiles.contains(referencedBlob.getKey()) == false) {
                    referencedBlobs.computeIfAbsent(
                        referencedBlob.getValue().getBatchedCompoundCommitTermAndGeneration(),
                        primaryTermAndGeneration -> new HashMap<>()
                    ).put(referencedBlob.getKey(), referencedBlob.getValue());
                } else {
                    recoveredBCCFilesUsedByRecoveredCommit.add(referencedBlob.getKey());
                }
            }

            List<BlobReference> previousBCCBlobs = new ArrayList<>(otherBlobs.size());
            // create a compound commit blob instance for the recovery commit
            for (BccBlob nonRecoveredBlob : otherBlobs) {
                if (BccBlob.startsWithBlobPrefix(nonRecoveredBlob.blobName())) {
                    PrimaryTermAndGeneration nonRecoveredTermGen = nonRecoveredBlob.termAndGeneration();

                    Map<String, BlobLocation> internalFiles = referencedBlobs.getOrDefault(nonRecoveredTermGen, Collections.emptyMap());
                    // We don't know which CCs are included in the non-recovered BCCs,
                    // hence the empty set for the included commits in the blob reference
                    BlobReference nonRecoveredBlobReference = new BlobReference(
                        nonRecoveredTermGen,
                        // Only the files of the recovered commit are known, not how much else the blob stores
                        CompactingGenerationalFilesCopyPolicy.UNKNOWN_BLOB_LENGTH,
                        internalFiles.keySet(),
                        Set.of(),
                        Set.of(),
                        // The recovered commit reads a generational file from the blob location it references, which is not necessarily
                        // in the recovered blob. The blob that stores that location tracks the file until Lucene deletes it locally.
                        generationalFilesOf(internalFiles.keySet())
                    );
                    internalFiles.forEach((key, value) -> {
                        var previous = blobLocations.put(key, new CommitAndBlobLocation(nonRecoveredBlobReference, value));
                        assert previous == null : key + ':' + previous;
                    });
                    primaryTermAndGenToBlobReference.put(nonRecoveredTermGen, nonRecoveredBlobReference);
                    previousBCCBlobs.add(nonRecoveredBlobReference);
                } else {
                    logger.warn(
                        () -> format(
                            "%s found object store file which does not match compound commit file naming pattern [%s]",
                            shardId,
                            nonRecoveredBlob
                        )
                    );
                }
            }

            var referencedBCCsForRecoveryCommit = previousBCCBlobs.stream()
                .filter(bccBlobReference -> referencedBlobs.containsKey(bccBlobReference.getPrimaryTermAndGeneration()))
                .collect(Collectors.toUnmodifiableSet());

            var recoveryBCCBlob = new BlobReference(
                recoveredBcc.primaryTermAndGeneration(),
                recoveredBcc.calculateBccBlobLength(),
                recoveredBCCFilesUsedByRecoveredCommit,
                referencedBCCsForRecoveryCommit,
                // During recovery we only read the latest stored commit,
                // hence we consider that the recovered blob reference contains only that commit
                Set.of(recoveredCommit.primaryTermAndGeneration()),
                // Only the generational files stored in the recovered blob, the others are tracked by the blobs that store them
                generationalFilesOf(recoveredBCCFilesUsedByRecoveredCommit)
            );

            assert primaryTermAndGenToBlobReference.containsKey(recoveredCommit.primaryTermAndGeneration()) == false;

            // TODO: ES-8235 Maybe structure BlobReference and related data structures better?
            // Populate dependent BlobReference data structures before we publish the recoveryBCCBlob
            // by adding it to primaryTermAndGenToBlobReference (i.e. the recovery might fail due to the index being deleted
            // while recovery is running and when we try to clean up some of the related data structures it can trip assertions
            // due to them being in a non-consistent state)
            recoveredBCCFilesUsedByRecoveredCommit.forEach(fileName -> {
                var fileBlobLocation = recoveredCommit.commitFiles().get(fileName);
                assert fileBlobLocation != null : fileName;
                var existing = blobLocations.put(fileName, new CommitAndBlobLocation(recoveryBCCBlob, fileBlobLocation));
                assert existing == null : fileName + ':' + existing;
            });

            var referencedBCCGenerationsByRecoveredCommit = BatchedCompoundCommit.computeReferencedBCCGenerations(recoveredCommit);
            commitReferencesInfos.put(
                recoveredCommit.primaryTermAndGeneration(),
                new CommitReferencesInfo(recoveredBcc.primaryTermAndGeneration(), referencedBCCGenerationsByRecoveredCommit)
            );

            primaryTermAndGenToBlobReference.put(recoveryBCCBlob.getPrimaryTermAndGeneration(), recoveryBCCBlob);

            var currentUnpromotableShardAssignedNodes = shardRoutingFinder.apply(shardId)
                .map(IndexShardRoutingTable::assignedUnpromotableShards)
                .orElse(List.of())
                .stream()
                .map(ShardRouting::currentNodeId)
                .collect(Collectors.toSet());

            primaryTermAndGenToBlobReference.values()
                .forEach(commit -> trackOutstandingUnpromotableShardCommitRef(currentUnpromotableShardAssignedNodes, commit));

            // Have to make sure to add old search nodes that were executing searches on the relocating shard
            // to make sure that related blobs won't get deleted after the relocation.
            for (BlobReference blobReference : primaryTermAndGenToBlobReference.values()) {
                Set<String> searchNodes = trackedSearchNodesPerCommitOnRelocationTarget != null
                    ? trackedSearchNodesPerCommitOnRelocationTarget.get(blobReference.getPrimaryTermAndGeneration())
                    : null;
                if (searchNodes != null && searchNodes.isEmpty() == false) {
                    trackOutstandingUnpromotableShardCommitRef(searchNodes, blobReference);
                }
            }

            // Retaining all pre-recovery commits for any requested consumers
            if (extraReferenceConsumers.hasNext()) {
                final var recoveredBlobReferences = List.copyOf(primaryTermAndGenToBlobReference.values());
                extraReferenceConsumers.forEachRemaining(consumer -> {
                    recoveredBlobReferences.forEach(AbstractRefCounted::incRef);
                    final var releasable = Releasables.assertOnce(() -> recoveredBlobReferences.forEach(AbstractRefCounted::decRef));
                    consumer.accept(new RecoveredCommitsReleasable(releasable, recoveredBlobReferences.size()));
                });
            }

            // Decrement all of the non-recovered BCCs that are not referenced by the recovered commit. The generational files tracked by
            // non-recovered BCCs are referenced by the recovered commit and are released once Lucene deletes them, like any other.
            for (BlobReference blobReference : primaryTermAndGenToBlobReference.values()) {
                if (blobReference.getPrimaryTermAndGeneration().equals(recoveryBCCBlob.getPrimaryTermAndGeneration()) == false) {
                    blobReference.removeAllLocalCommitsRefs();
                }
                if (referencedBCCGenerationsByRecoveredCommit.contains(blobReference.getPrimaryTermAndGeneration()) == false) {
                    blobReference.closedLocalReaders();
                }
            }

            recoveredPrimaryTerm = recoveredCommit.primaryTerm();
            recoveredGeneration = recoveredCommit.generation();
            recoveredNodeEphemeralId = recoveredCommit.nodeEphemeralId();
            recoveredTranslogStartFile = recoveredCommit.translogRecoveryStartFile();
            assert assertRecoveredCommitFilesHaveBlobLocations(Map.copyOf(recoveredCommit.commitFiles()), Map.copyOf(blobLocations));
            // We set the translog release end file to the ineffective value of -1 for the following reasons:
            // * We cannot use the translog start file as the release file, as it may have the HOLLOW_TRANSLOG_RECOVERY_START_FILE value.
            // * There should be no translog files to release for a recovering shard.
            // * We do not need to get the translog release end file from the commit user data.
            handleUploadedBcc(recoveredBcc, false, -1);
            // Recovered commits are already fully present in the object store; fire generation
            // listeners immediately so that callers of addListenerForUploadedGeneration do not
            // wait indefinitely for an upload that will never happen for these generations.
            fireUploadedGenerationListeners(recoveredBcc.lastCompoundCommit().generation());
        }

        public void setTrackedSearchNodesPerCommitOnRelocationTarget(
            @Nullable Map<PrimaryTermAndGeneration, Set<String>> trackedSearchNodesPerCommitOnRelocationTarget
        ) {
            this.trackedSearchNodesPerCommitOnRelocationTarget = trackedSearchNodesPerCommitOnRelocationTarget != null
                ? Collections.unmodifiableMap(trackedSearchNodesPerCommitOnRelocationTarget)
                : null;
        }

        /**
         * Schedule VBCC freeze and upload for the specified {@code generation}. The caller can be sure that the required
         * generation is either uploaded or scheduled for upload when the method returns.
         */
        public void ensureMaxGenerationToUploadForFlush(long generation) {
            if (isClosed()) {
                return;
            }
            final var virtualBcc = getCurrentVirtualBcc();
            if (virtualBcc == null) {
                assert assertGenerationIsUploadedOrPending(generation);
                return;
            }

            if (generation < virtualBcc.getPrimaryTermAndGeneration().generation()) {
                return;
            }

            assert virtualBcc.getMaxGeneration() >= generation
                : shardId
                    + " requested generation ["
                    + generation
                    + "] is larger than the max available generation ["
                    + virtualBcc.getMaxGeneration()
                    + "]";
            maybeFreezeAndUploadCurrentVirtualBcc(virtualBcc);
        }

        public VirtualBatchedCompoundCommit getCurrentVirtualBcc() {
            return currentVirtualBcc;
        }

        /**
         * Get the current {@link VirtualBatchedCompoundCommit}, or one of the {@link VirtualBatchedCompoundCommit} that are being
         * uploaded. Else, return null.
         *
         * Note the requested generation must correspond to either the current VBCC, one of the VBCC pending to be uploaded, or less than
         * or equal to the max uploaded generation.
         */
        public @Nullable VirtualBatchedCompoundCommit getVirtualBatchedCompoundCommit(PrimaryTermAndGeneration primaryTermAndGeneration) {
            var currentVirtualBcc = getCurrentVirtualBcc();
            if (currentVirtualBcc != null && currentVirtualBcc.getPrimaryTermAndGeneration().equals(primaryTermAndGeneration)) {
                return currentVirtualBcc;
            }
            var pendingUploadVirtualBcc = pendingUploadBccGenerations.get(primaryTermAndGeneration.generation());
            if (pendingUploadVirtualBcc != null) {
                assert pendingUploadVirtualBcc.commit().getPrimaryTermAndGeneration().equals(primaryTermAndGeneration);
                return pendingUploadVirtualBcc.commit();
            }
            // Check the recently-uploaded map: VBCCs are moved here after upload so chunk-fetch requests from search nodes can still be
            // served while the new-uploaded-commit notification is in flight (until the after-notification cleanup fires).
            var recentlyUploadedVbcc = recentlyUploadedVbccs.get(primaryTermAndGeneration.generation());
            if (recentlyUploadedVbcc != null) {
                assert recentlyUploadedVbcc.getPrimaryTermAndGeneration().equals(primaryTermAndGeneration);
                return recentlyUploadedVbcc;
            }

            // We did not find the generation, so it should be already uploaded.
            if (getMaxUploadedGeneration() >= 0) {
                checkGenerationIsUploadedOrPending(primaryTermAndGeneration.generation());
            } else {
                var recoveredGeneration = this.recoveredGeneration;
                if (primaryTermAndGeneration.generation() <= recoveredGeneration) {
                    throw new IllegalStateException(
                        "requested generation ["
                            + primaryTermAndGeneration.generation()
                            + "] is less than or equal to the recovered generation ["
                            + recoveredGeneration
                            + "]"
                    );
                }
            }

            return null;
        }

        public void readVirtualBatchedCompoundCommitChunk(
            final GetVirtualBatchedCompoundCommitChunkRequest request,
            final StreamOutput output
        ) throws IOException {
            PrimaryTermAndGeneration vbccTermGen = new PrimaryTermAndGeneration(
                request.getPrimaryTerm(),
                request.getVirtualBatchedCompoundCommitGeneration()
            );
            var vbcc = getVirtualBatchedCompoundCommit(vbccTermGen);
            if (vbcc == null) {
                // If the VBCC was not found, then it is already uploaded, so let the search shard query the blob store
                throw VirtualBatchedCompoundCommit.buildResourceNotFoundException(shardId, vbccTermGen);
            } else {
                // This length adjustment is needed because the last CC is not padded in a vBCC
                long length = Math.min(request.getLength(), vbcc.getTotalSizeInBytes() - request.getOffset());
                vbcc.getBytesByRange(request.getOffset(), length, output);
            }
        }

        @Override
        public ShardId shardId() {
            return shardId;
        }

        @Override
        public Long oldestCommitUploadStartTimeRelativeMillis() {
            return oldestCommitUploadStartTime;
        }

        private Optional<VirtualBatchedCompoundCommit> getMaxPendingUploadBcc() {
            return pendingUploadBccGenerations.values()
                .stream()
                .max(Comparator.comparing(PendingUploadVirtualBatchCompoundCommit::getPrimaryTermAndGeneration))
                .map(PendingUploadVirtualBatchCompoundCommit::commit);
        }

        private Optional<VirtualBatchedCompoundCommit> getUnpausedMaxPendingUploadBcc() {
            return pendingUploadBccGenerations.values()
                .stream()
                // Freezing a VBCC does not consult maxGenerationToUpload, so while the shard is relocating this map
                // can hold generations above the pinned bound. Whatever survives the filter is safe to hand out. If no
                // bound is pinned yet then the one markRelocating later pins is the max pending generation at that
                // point, which is at or above anything pending now.
                .filter(pending -> pauseUpload(pending.commit().getMaxGeneration()) == false)
                .max(Comparator.comparing(PendingUploadVirtualBatchCompoundCommit::getPrimaryTermAndGeneration))
                .map(PendingUploadVirtualBatchCompoundCommit::commit);
        }

        private Optional<VirtualBatchedCompoundCommit> getMaxPendingUploadBccBeforeGeneration(long generation) {
            return pendingUploadBccGenerations.values()
                .stream()
                .filter(pendingVbcc -> pendingVbcc.commit().getPrimaryTermAndGeneration().generation() < generation)
                .max(Comparator.comparingLong(pendingVbcc -> pendingVbcc.getPrimaryTermAndGeneration().generation()))
                .map(PendingUploadVirtualBatchCompoundCommit::commit);
        }

        /**
         * Reads the value range for the `@timestamp` field, for the commit's new additional segments,
         * from the underlying lucene directory of the passed-in commit.
         */
        private @Nullable TimestampFieldValueRange readTimestampFieldValueRangeAcrossAdditionalSegments(StatelessCommitRef reference) {
            assert Thread.holdsLock(this) == false : "This method does file IO so better avoid holding locks";
            var additionalSegmentNames = reference.getAdditionalFiles()
                .stream()
                .filter(luceneFileName -> Objects.equals(LuceneFilesExtensions.fromFile(luceneFileName), LuceneFilesExtensions.SI))
                .map(IndexFileNames::stripExtension)
                .collect(Collectors.toUnmodifiableSet());
            try {
                return IndexEngine.readTimestampFieldValueRangeAcrossSegments(
                    reference.getIndexCommit(),
                    additionalSegmentNames,
                    mappingLookupSupplier.get().getTimestampFieldType()
                );
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        /**
         * Add the given {@link StatelessCommitRef} to the current VBCC. If the current VBCC is null, a new
         * one will be created with the {@link StatelessCommitRef}'s generation and set to be the current
         * before appending.
         * @param reference The reference to be added
         * @param timestampFieldValueRange The `@timestamp` field value range from the passed-in commit
         * @return The VBCC that the given {@link StatelessCommitRef} has been added into.
         */
        private VirtualBatchedCompoundCommit appendCommit(
            StatelessCommitRef reference,
            @Nullable TimestampFieldValueRange timestampFieldValueRange
        ) {
            assert Thread.holdsLock(this);

            final String nodeEphemeralId = calculateNodeEphemeralId(reference);
            // The commit of a relocation handoff or of a hollowing is the one the next node to own the shard recovers. Storing all its
            // generational files in its blob lets that node release the older blobs that only generational files keep alive, which
            // nothing else can do while the shard stays on this node. Generational files are only copied by the first commit of a
            // VBCC, so such a commit starts a new VBCC unless the current one already copies all of them.
            final boolean copyAllGenerationalFiles = relocationUploadBoundListener != null || reference.isHollow();
            final var virtualBccToFreeze = currentVirtualBcc;
            if (copyAllGenerationalFiles && virtualBccToFreeze != null && currentVirtualBccCopiesAllGenerationalFiles == false) {
                logger.debug(
                    () -> Strings.format(
                        "%s freezing VBCC generation [%s] so that commit generation [%s] stores all generational files",
                        shardId,
                        virtualBccToFreeze.getPrimaryTermAndGeneration().generation(),
                        reference.getGeneration()
                    )
                );
                maybeFreezeAndUploadCurrentVirtualBcc(virtualBccToFreeze);
                assert currentVirtualBcc == null || isClosed() : "VBCC should have been frozen [state=" + state + ']';
            }
            if (currentVirtualBcc == null) {
                final var newVirtualBcc = new VirtualBatchedCompoundCommit(
                    shardId,
                    nodeEphemeralId,
                    reference.getPrimaryTerm(),
                    reference.getGeneration(),
                    this::latestBlobLocation,
                    threadPool::relativeTimeInMillis,
                    cacheRegionSizeInBytes,
                    estimatedMaxHeaderSizeInBytes,
                    uploadStreamHook(),
                    copyAllGenerationalFiles ? GenerationalFilesCopyPolicy.COPY_ALL : generationalFilesCopyPolicy(this::blobLength)
                );
                final boolean appended = newVirtualBcc.appendCommit(reference, useInternalFilesReplicatedContent, timestampFieldValueRange);
                assert appended : "append must be successful since the VBCC is new and empty";
                logger.trace(
                    () -> Strings.format(
                        "%s created new VBCC generation [%s]",
                        shardId,
                        newVirtualBcc.getPrimaryTermAndGeneration().generation()
                    )
                );
                currentVirtualBcc = newVirtualBcc;
                currentVirtualBccCopiesAllGenerationalFiles = copyAllGenerationalFiles;
            } else {
                // we know we flush after translog recovery.
                assert currentVirtualBcc.assertSameNodeEphemeralId(nodeEphemeralId);
                final boolean appended = currentVirtualBcc.appendCommit(
                    reference,
                    useInternalFilesReplicatedContent,
                    timestampFieldValueRange
                );
                assert appended : "append must be successful since append and freeze have exclusive access";
                logger.trace(
                    () -> Strings.format(
                        "%s appended CC generation [%s] to VBCC generation [%s]",
                        shardId,
                        reference.getGeneration(),
                        currentVirtualBcc.getPrimaryTermAndGeneration().generation()
                    )
                );
            }

            var pendingCompoundCommit = currentVirtualBcc.getLastPendingCompoundCommit();
            var statelessCompoundCommit = pendingCompoundCommit.getStatelessCompoundCommit();
            var commitPrimaryTermAndGeneration = statelessCompoundCommit.primaryTermAndGeneration();

            assert commitPrimaryTermAndGeneration.primaryTerm() == reference.getPrimaryTerm();
            assert commitPrimaryTermAndGeneration.generation() == reference.getGeneration();

            Set<PrimaryTermAndGeneration> referencedBCCs = new HashSet<>();
            BatchedCompoundCommit.appendBCCGenerations(referencedBCCs, statelessCompoundCommit);

            // For generational files used by local readers we must reference the original blob that contained them as Lucene might
            // delete the file and rely on the fact that in POSIX deleted files are kept around until the last process releases the
            // file handle, hence the generational files deletion tracking is not enough.
            for (Map.Entry<String, BlobLocation> entry : statelessCompoundCommit.commitFiles().entrySet()) {
                if (StatelessCompoundCommit.isGenerationalFile(entry.getKey())
                    && reference.getAdditionalFiles().contains(entry.getKey()) == false) {
                    CommitAndBlobLocation commitAndBlobLocation = blobLocations.get(entry.getKey());
                    if (commitAndBlobLocation != null) {
                        referencedBCCs.add(commitAndBlobLocation.blobReference.getPrimaryTermAndGeneration());
                    }
                }
            }

            // In the case where commits are appended at a high rate and blob reference are not released fast enough, the size of the
            // commitReferencesInfos can consume a significant amount of memory mainly due to referencedBCCs. To minimize, that impact
            // we use Set.copyOf that use a Set implementation more memory friendly than HashSet and reuse the referencedBCCs instance of
            // the previous CommitReferencesInfo if it contains the same PrimaryTermAndGeneration objects.
            if (referencedBCCs.equals(previousReferencedBccs)) {
                referencedBCCs = previousReferencedBccs;
            } else {
                referencedBCCs = Set.copyOf(referencedBCCs);
                previousReferencedBccs = referencedBCCs;
            }

            var previousCommitReferencesInfo = commitReferencesInfos.put(
                commitPrimaryTermAndGeneration,
                new CommitReferencesInfo(currentVirtualBcc.getPrimaryTermAndGeneration(), referencedBCCs)
            );

            assert previousCommitReferencesInfo == null
                : statelessCompoundCommit.primaryTermAndGeneration() + " was already present in " + commitReferencesInfos;

            return currentVirtualBcc;
        }

        private String calculateNodeEphemeralId(StatelessCommitRef reference) {
            // we need to carry over translog info when replaying from translog.
            if (reference.carryOverTranslog()) {
                assert reference.getTranslogRecoveryStartFile() == recoveredTranslogStartFile
                    : reference.getTranslogRecoveryStartFile() + " != " + recoveredTranslogStartFile;
                return recoveredNodeEphemeralId;
            } else {
                return ephemeralNodeIdSupplier.get();
            }
        }

        /**
         * Freezes the current VBCC, creates the associated {@link BlobReference}, resets it back to null
         * and upload it if it is the same instance as the specified VBCC. Otherwise this method is a noop.
         * @param expectedVirtualBcc The expected current VBCC instance
         */
        private void maybeFreezeAndUploadCurrentVirtualBcc(VirtualBatchedCompoundCommit expectedVirtualBcc) {
            assert expectedVirtualBcc.getShardId().equals(shardId);

            final BlobReference blobReference;
            synchronized (this) {
                if (currentVirtualBcc != expectedVirtualBcc) {
                    assert expectedVirtualBcc.isFrozen();
                    assert assertGenerationIsUploadedOrPending(expectedVirtualBcc.getPrimaryTermAndGeneration().generation());
                    logger.trace(
                        () -> Strings.format(
                            "%s VBCC generation [%s] is concurrently frozen",
                            shardId,
                            expectedVirtualBcc.getPrimaryTermAndGeneration().generation()
                        )
                    );
                    return;
                }
                if (isClosed()) {
                    logger.debug(
                        () -> Strings.format(
                            "%s aborting freeze for VBCC generation [%s] [state=%s]",
                            shardId,
                            expectedVirtualBcc.getPrimaryTermAndGeneration().generation(),
                            state
                        )
                    );
                    return;
                }
                final boolean frozen = expectedVirtualBcc.freeze();
                assert frozen : "freeze must be successful since it is invoked exclusively";

                // Create the blobReference which updates blobLocations, init search nodes commit usage tracking.
                // We do this prior to adding to pending upload generations since we rely on this for search commit registration.
                blobReference = createBlobReference(expectedVirtualBcc);

                final var previous = pendingUploadBccGenerations.put(
                    expectedVirtualBcc.getPrimaryTermAndGeneration().generation(),
                    new PendingUploadVirtualBatchCompoundCommit(expectedVirtualBcc, threadPool.relativeTimeInMillis())
                );
                assert previous == null : "expected null, but got " + previous;
                // reset after add to pending list so that vbcc is always visible as either pending or current
                currentVirtualBcc = null;
                // If there are no pending upload commits, this commit becomes the oldest since it's the only one.
                if (oldestCommitUploadStartTime == null) {
                    oldestCommitUploadStartTime = threadPool.relativeTimeInMillis();
                }
                logger.trace(
                    () -> Strings.format(
                        "%s reset current VBCC generation [%s] after freeze",
                        shardId,
                        expectedVirtualBcc.getPrimaryTermAndGeneration().generation()
                    )
                );
            }
            createAndRunCommitUpload(this, expectedVirtualBcc, blobReference);
        }

        protected boolean shouldUploadVirtualBcc(VirtualBatchedCompoundCommit virtualBcc) {
            return virtualBcc.sizeInBytesExcludingCopiedGenerationalFiles() >= bccUploadMaxSizeInBytes
                // This check is intended to catch a theoretical "runaway" scenario where copied generational files could accumulate
                // and produce very large commits.
                || virtualBcc.getTotalSizeInBytes() >= bccUploadMaxSizeInBytes * 4
                || virtualBcc.getPendingCompoundCommits().size() >= bccMaxAmountOfCommits;
        }

        private BlobReference createBlobReference(VirtualBatchedCompoundCommit virtualBcc) {
            assert isDeleted == false : "shard " + shardId + " is deleted when trying to add commit data";
            assert commitReferencesInfos.keySet().containsAll(virtualBcc.getPendingCompoundCommitGenerations())
                : "Commit references infos should be populated when new commits are appended";
            final var commitFiles = virtualBcc.getPendingCompoundCommits()
                .stream()
                .flatMap(pc -> pc.getCommitReference().getCommitFiles().stream())
                .collect(Collectors.toUnmodifiableSet());
            final var additionalFiles = virtualBcc.getPendingCompoundCommits()
                .stream()
                .flatMap(pc -> pc.getCommitReference().getAdditionalFiles().stream())
                .collect(Collectors.toUnmodifiableSet());

            var internalFiles = virtualBcc.getPendingCompoundCommits()
                .stream()
                // StatelessCompoundCommit#internalFiles contains additionalFiles + copied generational files
                .flatMap(pendingCompoundCommit -> pendingCompoundCommit.getStatelessCompoundCommit().internalFiles().stream())
                .collect(Collectors.toSet());
            final Set<String> trackedGenerationalFiles = generationalFilesOf(additionalFiles);

            // The blobs storing the commit files that are not internal to this blob are referenced so that they outlive this blob, which
            // a later recovery may read. Generational files copied into this blob are internal files and add no such reference: the
            // original blob tracks the file itself for as long as Lucene has it open locally (see trackedGenerationalFiles), and the
            // VBCC holds a Lucene commit reference that guarantees the file won't be deleted until the upload finishes. Generational
            // files that are not copied into this blob are referenced like any other file, at the latest location the commits of this
            // blob reference them at (see CommitAndBlobLocation#latestBlobLocation).
            var referencedBCCs = commitFiles.stream().filter(fileName -> internalFiles.contains(fileName) == false).map(fileName -> {
                final var commitAndBlobLocation = blobLocations.get(fileName);
                if (commitAndBlobLocation == null) {
                    final var message = Strings.format(
                        """
                            [%s] blobLocations missing [%s]; \
                            primaryTerm=%d, generation=%d, commitFiles=%s, additionalFiles=%s, blobLocations=%s""",
                        shardId,
                        fileName,
                        virtualBcc.getPrimaryTermAndGeneration().primaryTerm(),
                        virtualBcc.getPrimaryTermAndGeneration().generation(),
                        commitFiles,
                        additionalFiles,
                        blobLocations.keySet()
                    );
                    assert false : message;
                    throw new IllegalStateException(message);
                }
                return commitAndBlobLocation.latestBlobReference;
            }).collect(Collectors.toUnmodifiableSet());

            // create a compound commit blob instance for the new BCC
            var blobReference = new BlobReference(
                virtualBcc.getPrimaryTermAndGeneration(),
                virtualBcc.getTotalSizeInBytes(),
                additionalFiles,
                referencedBCCs,
                virtualBcc.getPendingCompoundCommitGenerations(),
                trackedGenerationalFiles,
                virtualBcc.getNotifiedSearchNodeIds()
            );

            if (primaryTermAndGenToBlobReference.putIfAbsent(blobReference.getPrimaryTermAndGeneration(), blobReference) != null) {
                throw new IllegalArgumentException(blobReference + " already exists");
            }

            // add pending blob locations for new files
            // Use getInternalLocations() to include copied generational files.
            virtualBcc.getInternalLocations().keySet().forEach(fileName -> {
                final BlobLocation blobLocation = virtualBcc.getBlobLocation(fileName);
                blobLocations.compute(fileName, (ignored, existing) -> {
                    if (existing == null) {
                        logger.trace("registering [{}]->[{}}]", fileName, blobReference.primaryTermAndGeneration);
                        return new CommitAndBlobLocation(blobReference, blobLocation);
                    } else {
                        assert StatelessCompoundCommit.isGenerationalFile(fileName)
                            && existing.blobLocation.blob() instanceof BccBlob existingBlob
                            && blobLocation.blob() instanceof BccBlob newBlob
                            && existingBlob.generation() < newBlob.generation() : fileName + ':' + existing + ':' + blobLocation;
                        logger.trace(
                            "{} generational file [{}] copied from [{}] to [{}], keeping [{}] for local readers",
                            shardId,
                            fileName,
                            existing.latestBlobLocation().getBatchedCompoundCommitTermAndGeneration(),
                            blobLocation.getBatchedCompoundCommitTermAndGeneration(),
                            existing.blobReference().getPrimaryTermAndGeneration()
                        );
                        // Later commits reference the copy, so that nodes recovering them do not depend on the older blob
                        return existing.withLatest(blobReference, blobLocation);
                    }
                });
            });
            return blobReference;
        }

        @Override
        public Set<PrimaryTermAndGeneration> resolveReferencedBCCsForCommit(long generation) {
            // It's possible that a background task such as force merge creates a commit after the shard
            // has relocated or closed and these commits are not appended into VBCCs nor uploaded.
            // In such cases we just respond back with an empty set since we're not tracking these.
            if (isClosed()) {
                return Set.of();
            }
            var commitReferencesInfo = getCommitReferencesInfoForGeneration(generation);
            return commitReferencesInfo.referencedBCCs();
        }

        private CommitReferencesInfo getCommitReferencesInfoForGeneration(long generation) {
            PrimaryTermAndGeneration primaryTermAndGeneration = resolvePrimaryTermForGeneration(generation);
            var commitReferencesInfo = commitReferencesInfos.get(primaryTermAndGeneration);
            assert commitReferencesInfo != null : commitReferencesInfos + " " + generation;
            return commitReferencesInfo;
        }

        public void markCommitDeleted(long generation) {
            var commitPrimaryTermAndGeneration = resolvePrimaryTermForGeneration(generation);
            var commitReferencesInfo = commitReferencesInfos.get(commitPrimaryTermAndGeneration);
            if (isClosed()) {
                return;
            }
            assert commitReferencesInfo != null;
            final var blobReference = primaryTermAndGenToBlobReference.get(commitReferencesInfo.storedInBCC());
            // This method should only be invoked after the VBCC has been uploaded, as it holds Lucene commit references. This ensures that
            // requests accessing the commit files can be served until the VBCC is uploaded to the blob store.
            if (blobReference == null) {
                throw new IllegalStateException(
                    Strings.format(
                        "Unable to mark commit with %s as deleted. "
                            + "recoveredGeneration: %s, recoveredPrimaryTerm: %s, allocationPrimaryTerm: %s, "
                            + "primaryTermAndGenToBlobReference: %s",
                        commitPrimaryTermAndGeneration,
                        recoveredGeneration,
                        recoveredPrimaryTerm,
                        allocationPrimaryTerm,
                        primaryTermAndGenToBlobReference
                    )
                );
            }
            blobReference.removeLocalCommitRef(commitPrimaryTermAndGeneration);
        }

        // Visible for testing.
        Map<PrimaryTermAndGeneration, BlobReference> getPrimaryTermAndGenToBlobReferences() {
            return primaryTermAndGenToBlobReference;
        }

        private PrimaryTermAndGeneration resolvePrimaryTermForGeneration(long generation) {
            return new PrimaryTermAndGeneration(
                generation == recoveredGeneration ? recoveredPrimaryTerm : allocationPrimaryTerm,
                generation
            );
        }

        public void markBccUploaded(BatchedCompoundCommit batchedCompoundCommit, final long translogReleaseEndFile) {
            handleUploadedBcc(batchedCompoundCommit, true, translogReleaseEndFile);
        }

        private void handleUploadedBcc(BatchedCompoundCommit uploadedBcc, boolean isUpload, final long translogReleaseEndFile) {
            assert isDeleted == false : "shard " + shardId + " is deleted when trying to handle uploaded commit " + uploadedBcc;
            final long newBccGeneration = uploadedBcc.primaryTermAndGeneration().generation(); // for managing pending uploads
            final long newGeneration = uploadedBcc.lastCompoundCommit().generation(); // for notifying generation listeners

            // We use two synchronized blocks to ensure:
            // 1. Listeners are completed outside the synchronized blocks
            // 2. BCC upload consumers are triggered in generation order
            // 3. latestUploadedBcc, pendingUploadBccGenerations and localUploadedGenerationListeners
            // are updated in a single synchronized block to avoid racing

            final List<ActionListener<UploadedBccInfo>> listenersToFire = new ArrayList<>();
            synchronized (this) {
                if (newBccGeneration <= getMaxUploadedBccGeneration()) {
                    if (isUpload) {
                        // Remove the BCC from the pending list regardless just in case
                        pendingUploadBccGenerations.remove(newBccGeneration);
                    }
                    assert false
                        : "out of order BCC generation ["
                            + newBccGeneration
                            + "] <= ["
                            + getMaxUploadedBccGeneration()
                            + "] for shard "
                            + shardId;
                    return;
                }

                if (uploadedBccConsumers != null) {
                    for (var consumer : uploadedBccConsumers) {
                        listenersToFire.add(ActionListener.wrap(consumer::accept, e -> {}));
                    }
                }
            }

            // From this point onwards the IndexDirectory can delete the local files and rely on the files that are uploaded
            // into the blob store, hence we just provide the Lucene file -> BlobLocation map for files that are already uploaded
            // as it's possible the blobLocations contains files from new commits that are not uploaded yet
            final Map<String, BlobFileRanges> uploadedFilesBlobLocations =
                // all blob locations uploaded since the shard started that are still in use
                blobLocations.entrySet()
                    .stream()
                    .filter(
                        blobLocationEntry -> blobLocationEntry.getValue()
                            .blobReference()
                            .getPrimaryTermAndGeneration()
                            .onOrBefore(uploadedBcc.primaryTermAndGeneration())
                    )
                    .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, e -> new BlobFileRanges(e.getValue().blobLocation())));

            assert uploadedFilesBlobLocations.values()
                .stream()
                .allMatch(
                    blobLocation -> blobLocation.getBatchedCompoundCommitTermAndGeneration()
                        .onOrBefore(uploadedBcc.primaryTermAndGeneration())
                ) : uploadedFilesBlobLocations + " vs " + uploadedBcc.primaryTermAndGeneration() + " " + uploadedBcc;
            final var uploadedBccInfo = new UploadedBccInfo(uploadedBcc, uploadedFilesBlobLocations, translogReleaseEndFile);
            // upload consumers must be triggered in generation order, hence trigger before removing from `pendingUploadBccGenerations`.
            Exception exception = null;
            try {
                ActionListener.onResponse(listenersToFire, uploadedBccInfo);
            } catch (Exception e) {
                assert false : e;
                exception = e;
            }

            listenersToFire.clear();
            synchronized (this) {
                assert newBccGeneration > getMaxUploadedBccGeneration()
                    : "out of order BCC generation ["
                        + newBccGeneration
                        + "] <= ["
                        + getMaxUploadedBccGeneration()
                        + "] for shard "
                        + shardId;
                latestUploadedBcc = uploadedBcc;
                if (isUpload) {
                    // Remove the BCC from the pending list *after* upload consumers but *before* generation listeners are fired.
                    // Move it into recentlyUploadedVbccs so chunk-fetch requests from search nodes can still be served during
                    // the notification window. The isClosed() check and the put are both inside this synchronized block, which is
                    // the same lock closeAndGetListeners() uses to set state=CLOSED. Therefore close() will either see the VBCC
                    // in recentlyUploadedVbccs (and drain it) or this branch will see isClosed()=true (and close it directly);
                    // there is no gap where the VBCC escapes both. The cleanup/timeout are scheduled later in afterCopies.
                    var removed = pendingUploadBccGenerations.remove(newBccGeneration);
                    assert removed != null : newBccGeneration + "not found";
                    var vbcc = removed.commit();
                    if (isClosed()) {
                        // Shard was closed while the upload was in-flight. close() already drained recentlyUploadedVbccs
                        // (it was empty at that point). Close the VBCC directly rather than adding it after the drain.
                        IOUtils.closeWhileHandlingException(vbcc);
                        return;
                    }
                    recentlyUploadedVbccs.put(newBccGeneration, vbcc);

                    var nextPendingUploadVbcc = pendingUploadBccGenerations.get(newBccGeneration + 1);
                    if (nextPendingUploadVbcc != null) {
                        oldestCommitUploadStartTime = nextPendingUploadVbcc.submittedForUploadRelativeMillis();
                    } else {
                        // Reset so that we don't track this uploaded commit as pending upload.
                        oldestCommitUploadStartTime = null;
                    }
                }
                if (localUploadedGenerationListeners != null) {
                    List<Tuple<Long, ActionListener<Void>>> listenersToReregister = null;
                    for (Tuple<Long, ActionListener<Void>> tuple : localUploadedGenerationListeners) {
                        Long generation = tuple.v1();
                        if (newGeneration >= generation) {
                            listenersToFire.add(tuple.v2().map(c -> null));
                        } else {
                            if (listenersToReregister == null) {
                                listenersToReregister = new ArrayList<>();
                            }
                            listenersToReregister.add(tuple);
                        }
                    }
                    localUploadedGenerationListeners = listenersToReregister;
                }
            }

            // It is OK for generation listeners to be completed out of generation order
            try {
                ActionListener.onResponse(listenersToFire, uploadedBccInfo);
            } catch (Exception e) {
                assert false : e;
                if (exception != null) {
                    exception.addSuppressed(e);
                } else {
                    exception = e;
                }
            }

            if (exception != null) {
                throw (RuntimeException) exception;
            }
        }

        /**
         * Gets the max uploaded BCC primary term and generation, by accessing the latest uploaded {@link BatchedCompoundCommit}
         * without synchronization, or null if no upload has happened.
         */
        @Nullable
        public PrimaryTermAndGeneration getMaxUploadedBccTermAndGen() {
            return latestUploadedBcc == null ? null : latestUploadedBcc.primaryTermAndGeneration();
        }

        /**
         * Gets the max uploaded BCC generation, by accessing the latest uploaded {@link BatchedCompoundCommit}
         * without synchronization, or -1 if no upload has happened.
         */
        public long getMaxUploadedBccGeneration() {
            return latestUploadedBcc == null ? -1 : latestUploadedBcc.primaryTermAndGeneration().generation();
        }

        /**
         * Gets the max uploaded generation, i.e. the generation of the last CC in the BCC, by accessing the
         * latest uploaded {@link BatchedCompoundCommit} without synchronization, or -1 if no upload has happened.
         */
        public long getMaxUploadedGeneration() {
            return latestUploadedBcc == null ? -1 : latestUploadedBcc.lastCompoundCommit().generation();
        }

        /**
         * Ensures that the provided generation is uploaded or pending and returns null. Otherwise, returns an error message.
         */
        private @Nullable String isUploadedOrPending(long generation) {
            final var maxPendingUploadBcc = getMaxPendingUploadBcc();
            final var maxUploadedCcGen = getMaxUploadedGeneration();
            if (generation > maxUploadedCcGen) {
                final String message = format(
                    "%s generation [%s] is not covered by either maxUploadedGeneration [%s] or maxPendingUploadBcc [%s] on node [%s]",
                    shardId,
                    generation,
                    maxUploadedCcGen,
                    maxPendingUploadBcc,
                    clusterService.localNode().getId()
                );
                assert maxPendingUploadBcc.isPresent() : message;
                final var maxPendingUploadCcGen = maxPendingUploadBcc.isPresent() ? maxPendingUploadBcc.get().getMaxGeneration() : -1L;
                if (generation > maxPendingUploadCcGen) {
                    return message;
                }
            }
            return null;
        }

        private boolean assertGenerationIsUploadedOrPending(long generation) {
            var errorMessage = isUploadedOrPending(generation);
            assert errorMessage == null : errorMessage;
            return true;
        }

        private void checkGenerationIsUploadedOrPending(long generation) {
            var errorMessage = isUploadedOrPending(generation);
            if (errorMessage != null) {
                assert false : errorMessage;
                throw new IllegalStateException(errorMessage);
            }
        }

        /**
         * Runs {@code uploadListener} when this commit is ready for upload (all lower-generation BCC uploads on the same shard have
         * finished). The listener is also used to propagate failures while waiting.
         */
        private void runUploadWhenCommitIsReady(ActionListener<Void> uploadListener, long generation) {
            Optional<VirtualBatchedCompoundCommit> optVBCC = getMaxPendingUploadBccBeforeGeneration(generation);
            if (optVBCC.isPresent() == false) {
                uploadListener.onResponse(null);
            } else {
                long vbccGeneration = optVBCC.get().getPrimaryTermAndGeneration().generation();
                logger.trace("{} waiting for commit [{}] to finish before uploading commit [{}]", shardId, vbccGeneration, generation);
                addListenerForLocalUploadedGeneration(vbccGeneration, uploadListener.delegateFailure((unusedListener, unusedResponse) -> {
                    assert pendingUploadBccGenerations.containsKey(vbccGeneration) == false
                        : "missingGeneration [" + vbccGeneration + "] still in " + pendingUploadBccGenerations.keySet();
                    runUploadWhenCommitIsReady(uploadListener, generation);
                }));
            }
        }

        private void sendNewCommitNotification(
            IndexShardRoutingTable shardRoutingTable,
            StatelessCompoundCommit lastCompoundCommit,
            long batchedCompoundCommitGeneration,
            PrimaryTermAndGeneration maxUploadedBccTermAndGen
        ) {
            assert isRelocating() == false || lastCompoundCommit.generation() <= maxGenerationToUpload
                : "Request generation="
                    + lastCompoundCommit.generation()
                    + " maxGenerationToUpload="
                    + maxGenerationToUpload
                    + " state="
                    + state;

            final long sentAt = threadPool.relativeTimeInMillis();
            lastNewCommitNotificationSentTimestamp = sentAt;
            statelessCommitNotificationPublisher.sendNewCommitNotification(
                shardRoutingTable,
                lastCompoundCommit,
                batchedCompoundCommitGeneration,
                maxUploadedBccTermAndGen,
                clusterService.state().version(),
                clusterService.localNode().getId(),
                ActionListener.runBefore(ActionListener.wrap(Void -> {
                    // Do NOT update uploadedGenerationNotified since it is used for file deleting tracking
                    // TODO: Process the response for old commits that are no-longer-in-use similar to how it is done on upload
                    // notification
                    notifyCommitNotificationSuccessListeners(lastCompoundCommit.generation());
                }, e -> logNotificationException(lastCompoundCommit.generation(), batchedCompoundCommitGeneration, "create", e)),
                    () -> bccNotificationTimeHistogram.record(
                        threadPool.relativeTimeInMillis() - sentAt,
                        Map.of(NOTIFICATION_UPLOADED_ATTRIBUTE_KEY, false)
                    )
                )
            );
        }

        private void notifyCommitNotificationSuccessListeners(long compoundCommitGeneration) {
            var consumer = commitNotificationSuccessListeners.get(shardId);
            if (consumer != null) {
                consumer.accept(compoundCommitGeneration);
            }
        }

        /**
         * Broadcasts notification of a new uploaded BCC to all the search nodes hosting a replica shard for the given shard commit. The
         * {@code afterNotification} releasable is invoked exactly once, either when the search tier responds (success or failure) or when
         * {@link #releaseFilesAfterNotificationTimeout} elapses, whichever comes first. The upload path uses this hook to delay closing
         * the {@link VirtualBatchedCompoundCommit} (and dec-reffing the blob reference), keeping its local files available to search
         * nodes while they catch up with the new BCC.
         */
        private void sendNewUploadedCommitNotification(
            BlobReference blobReference,
            BatchedCompoundCommit uploadedBcc,
            Releasable afterNotification
        ) {
            assert uploadedBcc != null;

            var notificationCommitGeneration = uploadedBcc.lastCompoundCommit().generation();
            var notificationCommitBCCDependencies = resolveReferencedBCCsForCommit(notificationCommitGeneration);
            Optional<IndexShardRoutingTable> shardRoutingTable = shardRoutingFinder.apply(uploadedBcc.shardId());
            Optional<Set<String>> optCurrentRoutingNodesWithAssignedSearchShards = shardRoutingTable.map(
                routingTable -> routingTable.assignedUnpromotableShards()
                    .stream()
                    .filter(ShardRouting::assignedToNode)
                    .map(ShardRouting::currentNodeId)
                    .collect(Collectors.toSet())
            );

            var allSearchNodesRetainingCommits = getAllSearchNodesRetainingCommits();
            // If the optional shardRoutingTable is empty, i.e. null, the index is either still being created and just deleted.
            // In both cases, we can short-circuit the notification and commit-in-use fetching. The short-circuiting updates
            // uploadedGenerationNotified but otherwise is a noop. Commits of a deleted index will be released when `unregistered()`
            // is called or when StaleIndicesGCService runs.
            if (shardRoutingTable.isEmpty()) {
                // No search nodes hold shard commit references.
                // Initializing or deleting the index.

                logger.debug("shardRoutingTable.isEmpty() == true");
                logger.debug("allSearchNodesRetainingCommits: \n{}", allSearchNodesRetainingCommits);

                // This is a noop, but do it for completeness anyway.
                trackOutstandingUnpromotableShardCommitRef(Set.of(), blobReference);
                lastNewCommitNotificationSentTimestamp = threadPool.relativeTimeInMillis();

                // Other than updating uploadedGenerationNotified, this is effectively a noop as well.
                onNewUploadedCommitNotificationResponse(
                    Set.of(),
                    uploadedBcc.primaryTermAndGeneration().generation(),
                    notificationCommitGeneration,
                    notificationCommitBCCDependencies,
                    Set.of()
                );
                // No search tier to wait for; release immediately.
                afterNotification.close();
                return;
            }

            Set<String> currentRoutingNodesWithAssignedSearchShards = optCurrentRoutingNodesWithAssignedSearchShards.orElse(Set.of());

            // We may not have currently assigned shards, or even an index, but it is possible that we still have some search nodes that
            // recently held search shards that may still be actively using shard commits. We'll send out requests to the old search nodes
            // as well as any current search nodes.
            trackOutstandingUnpromotableShardCommitRef(currentRoutingNodesWithAssignedSearchShards, blobReference);
            lastNewCommitNotificationSentTimestamp = threadPool.relativeTimeInMillis();
            var initializingShardNodeIds = shardRoutingTable.map(
                routingTable -> routingTable.assignedUnpromotableShards()
                    .stream()
                    .filter(ShardRouting::initializing)
                    .map(ShardRouting::currentNodeId)
                    .collect(Collectors.toSet())
            ).orElse(Set.of());
            assert currentRoutingNodesWithAssignedSearchShards.containsAll(initializingShardNodeIds);

            statelessCommitNotificationPublisher.sendNewUploadedCommitNotificationAndFetchInUseCommits(
                shardRoutingTable.get(),
                currentRoutingNodesWithAssignedSearchShards,
                allSearchNodesRetainingCommits,
                uploadedBcc,
                clusterService.state().version(),
                clusterService.localNode().getId(),
                clusterService,
                ActionListener.wrap(searchNodesAndCommitsResult -> {
                    // afterNotification.close() may trigger VBCC cleanup, which involves blocking I/O (blob cache reads via
                    // Lucene commit deletion). Fork to generic to avoid blocking the transport thread.
                    threadPool.generic().execute(afterNotification::close);
                    onNewUploadedCommitNotificationResponse(
                        // Open PITs might be transferred between search nodes during relocations, for that reason we are conservative,
                        // and we just consider responses from started or old nodes retaining commits, that way we won't delete any
                        // commit related to that initializing node until the PIT contexts are transferred to the new target node.
                        Sets.difference(searchNodesAndCommitsResult.allSearchNodes(), initializingShardNodeIds),
                        uploadedBcc.primaryTermAndGeneration().generation(),
                        notificationCommitGeneration,
                        notificationCommitBCCDependencies,
                        searchNodesAndCommitsResult.commitsInUse()
                    );
                }, e -> {
                    // Treat failures the same as a successful response: the indexing node cannot meaningfully wait any longer.
                    threadPool.generic().execute(afterNotification::close);
                    logNotificationException(
                        notificationCommitGeneration,
                        uploadedBcc.primaryTermAndGeneration().generation(),
                        "upload",
                        e
                    );
                })
            );
        }

        private void logNotificationException(long generation, long bccGeneration, String verb, Exception e) {
            Throwable cause = ExceptionsHelper.unwrapCause(e);
            if (cause instanceof ConnectTransportException) {
                logger.debug(
                    () -> format(
                        "%s failed to notify search shards after " + verb + " commit of gen [%s] (BCC [%s]) due to connection issues",
                        shardId,
                        generation,
                        bccGeneration
                    ),
                    e
                );
            } else if (isExpectedNotificationDeliveryFailure(cause)) {
                logger.debug(
                    () -> format(
                        "%s failed to notify search shards after "
                            + verb
                            + " commit of gen [%s] (BCC [%s]) "
                            + "because a search shard was not available (closed, relocating or removed)",
                        shardId,
                        generation,
                        bccGeneration
                    ),
                    e
                );
            } else {
                logger.warn(
                    () -> format(
                        "%s failed to notify search shards after " + verb + " commit of gen [%s] (BCC [%s])",
                        shardId,
                        generation,
                        bccGeneration
                    ),
                    e
                );
            }
        }

        /**
         * A new-commit notification only informs search shards that a fresher commit is available; failing to deliver it is expected
         * and harmless whenever the target search shard was not in a state to receive it: its copy is closed / closing or relocating,
         * the index was closed or removed, or the node/connection is going away. Note the notification already waits for the shard's
         * engine to start, so a shard that is merely still recovering does not fail here. In all these cases there is no data impact -
         * a fresh copy reads the latest commit during recovery and a live shard keeps receiving later notifications - and the indexing
         * node cannot meaningfully wait any longer, so we log these races at DEBUG rather than WARN. Only genuinely unexpected failures
         * remain at WARN.
         */
        private static boolean isExpectedNotificationDeliveryFailure(Throwable cause) {
            // ShardNotFound / IndexNotFound / IllegalIndexShardState / NoShardAvailable / UnavailableShards / AlreadyClosed.
            if (TransportActions.isShardNotAvailableException(cause)) {
                return true;
            }
            if (cause instanceof IndexClosedException || cause instanceof NodeClosedException) {
                return true;
            }
            // No live engine for the search shard: the copy has closed/is closing, or is momentarily between engines during a reset
            // (the notification path already waits out an ongoing recovery). See
            // TransportNewCommitNotificationAction#ENGINE_NOT_STARTED_MESSAGE.
            return cause instanceof EngineException
                && TransportNewCommitNotificationAction.ENGINE_NOT_STARTED_MESSAGE.equals(cause.getMessage());
        }

        /**
         * Asks all the search shards what commits they are still actively using for reads. Only sends out requests if the index shard is
         * still maintaining commits older than the latest one, when there is the potential to delete old commits found to be no longer in
         * use. Any old commits newly discovered to have been released by all search shards can be flagged for deletion.
         */
        private void pollSearchShardsForInUseOldCommits() {
            final BatchedCompoundCommit latestBatchedCompoundCommitUploaded;
            final BlobReference latestBlobReference;
            final CommitReferencesInfo latestCommitReferencesInfo;

            // Get latest uploaded stateless compound commit and the respective compound commit blob
            synchronized (this) {
                if (latestUploadedBcc == null) {
                    return;
                }
                latestBatchedCompoundCommitUploaded = latestUploadedBcc;
                PrimaryTermAndGeneration termGen = latestBatchedCompoundCommitUploaded.primaryTermAndGeneration();
                latestBlobReference = primaryTermAndGenToBlobReference.get(termGen);
                assert latestBlobReference != null : "could not find latest " + termGen + " in compound commit blobs";
                latestCommitReferencesInfo = commitReferencesInfos.get(
                    latestBatchedCompoundCommitUploaded.lastCompoundCommit().primaryTermAndGeneration()
                );
                assert latestCommitReferencesInfo != null
                    : "Unable to get latest commit reference info from " + latestBatchedCompoundCommitUploaded;
            }

            final boolean anyOldBlobReferencesStillInUse = primaryTermAndGenToBlobReference.values()
                .stream()
                .anyMatch(
                    blobReference -> latestCommitReferencesInfo.referencesBCC(blobReference.primaryTermAndGeneration) == false
                        && blobReference.isExternalReadersClosed() == false
                );

            // Resend the notification if older blob references are still in use
            if (anyOldBlobReferencesStillInUse) {
                logger.debug("sending new commit notifications for inactive or routing changed shard [{}]", shardId);
                // No cleanup to defer: this is a repeated notification for an already-uploaded BCC. The original upload's VBCC was
                // already released when its own notification cycle completed.
                sendNewUploadedCommitNotification(latestBlobReference, latestBatchedCompoundCommitUploaded, () -> {});
            } else {
                lastNewCommitNotificationSentTimestamp = threadPool.relativeTimeInMillis();
            }
        }

        /**
         * Register a listener that is invoked once a BCC containing CC with the given generation has been uploaded to the object store.
         * The listener is invoked only once.
         *
         * @param generation the commit generation
         * @param listener the listener
         */
        private void addListenerForUploadedGeneration(long generation, ActionListener<Void> listener) {
            boolean completeListenerSuccess = false;
            boolean completeListenerClosed = false;
            synchronized (this) {
                if (isClosed()) {
                    completeListenerClosed = true;
                } else if (latestFullyUploadedCcGeneration >= generation) {
                    // TODO: different listeners may want ccGen or bccGen and should be handled separately. See also ES-8261
                    // Location already visible, just call the listener
                    completeListenerSuccess = true;
                } else {
                    List<Tuple<Long, ActionListener<Void>>> listeners = generationListeners;
                    ActionListener<Void> contextPreservingListener = ContextPreservingActionListener.wrapPreservingContext(
                        listener,
                        threadPool.getThreadContext()
                    );
                    if (listeners == null) {
                        listeners = new ArrayList<>();
                    }
                    listeners.add(new Tuple<>(generation, contextPreservingListener));
                    generationListeners = listeners;
                }
            }

            if (completeListenerClosed) {
                if (relocated) {
                    listener.onFailure(new UnavailableShardsException(shardId, "shard relocated"));
                } else {
                    listener.onFailure(new AlreadyClosedException("shard [" + shardId + "] has already been closed"));
                }
            } else if (completeListenerSuccess) {
                listener.onResponse(null);
            }
        }

        /**
         * Creates a once-guarded cleanup for the VBCC at {@code gen}, schedules the notification timeout, and returns the cleanup for
         * the caller to pass to {@link #sendNewUploadedCommitNotification} as {@code afterNotification}. When first invoked (either by
         * the caller or by the scheduled timeout), the cleanup atomically removes the VBCC from {@link #recentlyUploadedVbccs} and
         * closes it. Subsequent invocations are no-ops. Because the removal is a single
         * {@link java.util.concurrent.ConcurrentHashMap#remove} call, at most one thread ever closes the VBCC, even if the timeout,
         * the notification response, and {@link #close()} race.
         * <p>
         * If {@link #close()} has already drained {@link #recentlyUploadedVbccs} (shard closed while upload was in-flight), the VBCC
         * is gone and the cleanup becomes a no-op; the caller should still check {@link #isClosed()} and skip the notification.
         * <p>
         * When {@link #releaseFilesAfterNotificationTimeout} is zero the cleanup fires synchronously before this method returns, so
         * the caller's subsequent {@link Releasable#close()} call becomes a no-op.
         */
        Releasable scheduleNotificationCleanup(long gen, Runnable onBeforeCleanup) {
            final Releasable cleanup = Releasables.releaseOnce(() -> {
                onBeforeCleanup.run();
                VirtualBatchedCompoundCommit vbcc = recentlyUploadedVbccs.remove(gen);
                if (vbcc != null) {
                    IOUtils.closeWhileHandlingException(vbcc);
                }
            });
            if (releaseFilesAfterNotificationTimeout.equals(TimeValue.ZERO)) {
                // Timeout disabled: fire immediately, do not wait for the search tier response.
                Releasables.close(cleanup);
            } else {
                threadPool.schedule(cleanup::close, releaseFilesAfterNotificationTimeout, threadPool.generic());
            }
            return cleanup;
        }

        /**
         * Register a listener that is invoked once the local BCC upload for the given generation has
         * completed. Unlike {@link #addListenerForUploadedGeneration}, this does <em>not</em> wait for
         * copies to split targets. Used internally to sequence uploads without blocking on copies.
         */
        private void addListenerForLocalUploadedGeneration(long generation, ActionListener<Void> listener) {
            boolean completeListenerSuccess = false;
            boolean completeListenerClosed = false;
            synchronized (this) {
                if (isClosed()) {
                    completeListenerClosed = true;
                } else if (getMaxUploadedGeneration() >= generation) {
                    completeListenerSuccess = true;
                } else {
                    List<Tuple<Long, ActionListener<Void>>> listeners = localUploadedGenerationListeners;
                    ActionListener<Void> contextPreservingListener = ContextPreservingActionListener.wrapPreservingContext(
                        listener,
                        threadPool.getThreadContext()
                    );
                    if (listeners == null) {
                        listeners = new ArrayList<>();
                    }
                    listeners.add(new Tuple<>(generation, contextPreservingListener));
                    localUploadedGenerationListeners = listeners;
                }
            }

            if (completeListenerClosed) {
                if (relocated) {
                    listener.onFailure(new UnavailableShardsException(shardId, "shard relocated"));
                } else {
                    listener.onFailure(new AlreadyClosedException("shard [" + shardId + "] has already been closed"));
                }
            } else if (completeListenerSuccess) {
                listener.onResponse(null);
            }
        }

        /**
         * Notifies all listeners registered via {@link #addListenerForUploadedGeneration} for generations
         * up to and including {@code ccGeneration}. Called after the local upload and any copies to split
         * targets are complete.
         */
        void fireUploadedGenerationListeners(long ccGeneration) {
            final List<ActionListener<Void>> listenersToFire = new ArrayList<>();
            synchronized (this) {
                latestFullyUploadedCcGeneration = Math.max(latestFullyUploadedCcGeneration, ccGeneration);
                if (generationListeners != null) {
                    List<Tuple<Long, ActionListener<Void>>> remaining = null;
                    for (var tuple : generationListeners) {
                        if (latestFullyUploadedCcGeneration >= tuple.v1()) {
                            listenersToFire.add(tuple.v2());
                        } else {
                            if (remaining == null) {
                                remaining = new ArrayList<>();
                            }
                            remaining.add(tuple);
                        }
                    }
                    generationListeners = remaining;
                }
            }
            // It is OK for generation listeners to be completed out of generation order.
            ActionListener.onResponse(listenersToFire, null);
        }

        /**
         * Register a consumer that is invoked everytime a new commit has been uploaded to the object store
         * @param consumer the consumer
         */
        public void addConsumerForNewUploadedBcc(Consumer<UploadedBccInfo> consumer) {
            synchronized (this) {
                if (isClosed() == false) {
                    if (uploadedBccConsumers == null) {
                        uploadedBccConsumers = new ArrayList<>();
                    }
                    uploadedBccConsumers.add(consumer);
                }
            }
        }

        private List<ActionListener<Void>> closeAndGetListeners() {
            List<Tuple<Long, ActionListener<Void>>> localListenersToFail;
            List<Tuple<Long, ActionListener<Void>>> fullListenersToFail;
            synchronized (this) {
                if (isClosed()) {
                    return Collections.emptyList();
                }
                state = State.CLOSED;
                localListenersToFail = localUploadedGenerationListeners;
                localUploadedGenerationListeners = null;
                fullListenersToFail = generationListeners;
                generationListeners = null;
                uploadedBccConsumers = null;
            }

            Stream<ActionListener<Void>> local = localListenersToFail != null
                ? localListenersToFail.stream().map(Tuple::v2)
                : Stream.empty();
            Stream<ActionListener<Void>> full = fullListenersToFail != null ? fullListenersToFail.stream().map(Tuple::v2) : Stream.empty();
            return Stream.concat(local, full).collect(Collectors.toList());
        }

        private void close() {
            List<ActionListener<Void>> listenersToFail = closeAndGetListeners();
            final var virtualBcc = currentVirtualBcc;
            if (virtualBcc != null) {
                // Release commit references held by the current VBCC
                // TODO: maybe upload before releasing in some cases as a future optimization?
                IOUtils.closeWhileHandlingException(virtualBcc);
            }
            // Drain VBCCs that are still in the notification window. Each remove() is atomic, preventing the
            // scheduled notification timeout (or a concurrent response handler) from double-closing a VBCC.
            for (Long gen : new ArrayList<>(recentlyUploadedVbccs.keySet())) {
                VirtualBatchedCompoundCommit vbcc = recentlyUploadedVbccs.remove(gen);
                if (vbcc != null) {
                    IOUtils.closeWhileHandlingException(vbcc);
                }
            }
            assert recentlyUploadedVbccs.isEmpty();

            if (listenersToFail.isEmpty() == false) {
                // Have to fork, because we are on applier thread and thus if a listener uses cluster state it will fail.
                // using generic is safe, since we close all shards (but not the stores) before shutting down thread pools.
                threadPool.generic()
                    .execute(
                        () -> ActionListener.onFailure(
                            listenersToFail,
                            new AlreadyClosedException("shard [" + shardId + "] has already been closed")
                        )
                    );
            }
        }

        private void unregistered() {
            if (isDeleted) {
                // clear all unpromotable references
                updateUnpromotableShardAssignedNodes(Set.of(), Long.MAX_VALUE, Set.of());
                primaryTermAndGenToBlobReference.values().forEach(blobReference -> {
                    blobReference.closedLocalReaders();
                    blobReference.removeAllLocalCommitsRefs();
                    blobReference.removeAllGenerationalFilesRefs();
                });
            }
        }

        /// Installs `uploadBoundListener` as [#relocationUploadBoundListener]. See [StatelessCommitService#installUploadBoundListener].
        private void installUploadBoundListener(SubscribableListener<Long> uploadBoundListener) {
            synchronized (this) {
                assert state == State.RUNNING || state == State.CLOSED : "unexpected state during installUploadBoundListener: " + state;
                assert relocationUploadBoundListener == null
                    : "existing relocation upload bound listener during installUploadBoundListener";
                if (state == State.CLOSED) {
                    // Shard was concurrently closed. Throw and let the relocation source fail the upload bound listener.
                    throw new AlreadyClosedException("shard [" + shardId + "] has already been closed");
                }
                relocationUploadBoundListener = uploadBoundListener;
            }
            // Clear the relocationUploadBoundListener if the relocation source abandons the handoff before markRelocating.
            // If markRelocating completed it first, markRelocationFailed clears it instead on failure.
            uploadBoundListener.addListener(ActionListener.wrap(ignored -> {}, e -> {
                synchronized (this) {
                    if (relocationUploadBoundListener == uploadBoundListener) {
                        relocationUploadBoundListener = null;
                    } else {
                        assert false : "relocation upload bound listener was replaced or cleared before being failed";
                    }
                }
            }));
        }

        private void markRelocating(long minRelocatedGeneration, ActionListener<Void> listener) {
            long toWaitFor;
            SubscribableListener<Long> boundListener;
            synchronized (this) {
                if (state == State.CLOSED) {
                    // Shard was concurrently closed. Throw and let the relocation source fail the upload bound listener.
                    throw new AlreadyClosedException("shard [" + shardId + "] has already been closed");
                }

                if (state != State.RUNNING || relocationUploadBoundListener == null || relocationUploadBoundListener.isDone()) {
                    final String message = "shard ["
                        + shardId
                        + "] cannot be marked as relocating: state ["
                        + state
                        + "], upload bound listener ["
                        + (relocationUploadBoundListener == null ? "absent" : "already completed")
                        + "]";
                    assert false : message;
                    throw new IllegalStateException(message);
                }
                // We wait for the max generation we see at the moment to be uploaded. Generations are always uploaded in order so this
                // logic works. Additionally, at minimum we wait for minRelocatedGeneration to be uploaded. It is possible it has already
                // been uploaded which would make the listener be triggered immediately.
                ensureMaxGenerationToUploadForFlush(minRelocatedGeneration);
                // Also include the max uploaded generation, so that a merge uploaded after the final flush but before this lock is
                // taken cannot leave the bound below an already-uploaded generation.
                toWaitFor = Math.max(getMaxPendingOrUploadedGeneration(), minRelocatedGeneration);
                assert toWaitFor >= minRelocatedGeneration : toWaitFor + " < " + minRelocatedGeneration;
                assert assertGenerationIsUploadedOrPending(toWaitFor);

                maxGenerationToUpload = toWaitFor;
                state = State.RELOCATING;
                final var old = deferredStaleBlobDeletions.getAndSet(List.of());
                assert old == null : "found non-null deferred stale blob deletions before relocating " + old;
                boundListener = relocationUploadBoundListener;
            }

            // Completed outside the lock so that subscribers do not run under it
            boundListener.onResponse(toWaitFor);
            addListenerForUploadedGeneration(toWaitFor, listener);
        }

        private void markSplitting(ShardId targetShardId) {
            logger.debug("marking split starting for {}", targetShardId);
            var absent = copyTargets.add(targetShardId);
            assert absent : "target shard " + targetShardId + " already marked as splitting from " + shardId;
        }

        private void markSplitEnding(ShardId targetShardId, boolean failed) {
            logger.debug("marking split ending for {}", targetShardId);
            var present = copyTargets.remove(targetShardId);
            assert failed || present : "target shard " + targetShardId + " not currently splitting from " + shardId;
        }

        private Set<ShardId> getSplitTargets() {
            return Collections.unmodifiableSet(copyTargets);
        }

        /**
         * This method will mark a shard as fully relocated. At this point, no more commits can ever be uploaded for this instance of shard
         * commit state.
         */
        private void markRelocated() {
            List<ActionListener<Void>> listenersToFail;
            synchronized (this) {
                if (state != State.CLOSED) {
                    relocated = true;
                    listenersToFail = closeAndGetListeners();
                } else {
                    listenersToFail = Collections.emptyList();
                }
                assert state == State.CLOSED : "unexpected state: " + state;
                final var deferred = deferredStaleBlobDeletions.getAndSet(null);
                assert deferred != null : "deferred stale blob deletions should have been initialized";
                // Discard deferred deletions since the new primary will take over
            }

            ActionListener.onFailure(listenersToFail, new UnavailableShardsException(shardId, "shard relocated"));
        }

        /**
         * This method will transition the shard back to RUNNING and allow new generations to be uploaded.
         */
        private void markRelocationFailed() {
            synchronized (this) {
                if (state != State.CLOSED) {
                    assert state == State.RELOCATING;
                    maxGenerationToUpload = Long.MAX_VALUE;
                    state = State.RUNNING;

                    assert relocationUploadBoundListener != null && relocationUploadBoundListener.isDone()
                        : "relocation upload bound listener should have been completed by markRelocating";
                    // Cleared last, as getLatestVirtualBccForUnpromotableRecovery hands out the current VBCC once this is null
                    relocationUploadBoundListener = null;
                }
                // If the index is concurrently deleted, the state will be CLOSED. We always want to reprocess the deferred deletions.
                final var deferred = deferredStaleBlobDeletions.getAndSet(null);
                assert deferred != null : "deferred stale blob deletions should have been initialized";
                deferred.forEach(BlobReference::clearResources);
            }
        }

        public long getMaxPendingOrUploadedGeneration() {
            // Read order is important
            final long maxPendingUploadBcc = getMaxPendingUploadBcc().map(VirtualBatchedCompoundCommit::getMaxGeneration).orElse(-1L);
            final long maxUploadedCcGen = getMaxUploadedGeneration();
            return Math.max(maxPendingUploadBcc, maxUploadedCcGen);
        }

        public void markIndexDeleting() {
            isDeletingIndex = true;
        }

        public boolean isDeletingIndex() {
            return isDeletingIndex;
        }

        /**
         * Marks the shard as deleted. Any related {@link ShardCommitState.BlobReference} will be deleted in the upcoming {@link #close()}.
         */
        public void delete() {
            /// TODO: isDeletingIndex may not be set here due to a race between a shard close (e.g. triggered by a
            /// relocation) and a concurrent index deletion. See #6183.
            /// This is safe (no theoretical leak found and any blobs not cleaned up via the normal path should be
            /// covered by StaleIndicesGCService) but we should eventually fix for completeness' sake.

            // idempotent
            synchronized (this) {
                isDeleted = true;
            }
        }

        /**
         * Updates the internal state with the latest information on what commits are still in use by search nodes.
         *
         * @param searchNodes combined set of all the search nodes with shard replicas.
         * @param bccNotificationGeneration the BCC generation used for the new commit notification
         * @param commitNotificationGeneration the commit generation used for the new commit notification
         * @param notificationCommitBCCDependencies the set of BCC dependencies for the commit sent in the new commit notification
         * @param primaryTermAndGenerationsInUse combined set of all the PrimaryTermAndGeneration commits in use by all search shards.
         */
        void onNewUploadedCommitNotificationResponse(
            Set<String> searchNodes,
            long bccNotificationGeneration,
            long commitNotificationGeneration,
            Set<PrimaryTermAndGeneration> notificationCommitBCCDependencies,
            Set<PrimaryTermAndGeneration> primaryTermAndGenerationsInUse
        ) {
            if (state == State.CLOSED) {
                return;
            }

            if (uploadedGenerationNotified.getAndAccumulate(commitNotificationGeneration, Math::max) > commitNotificationGeneration) {
                // no need to process backwards commit notifications
                // (but would be safe - and we rely on it, this check is just an optimistic check)
                logger.debug(
                    () -> format(
                        "%s ignoring backwards uploaded commit notification response for commit generation [%s]",
                        shardId,
                        commitNotificationGeneration
                    )
                );
                return;
            }

            logger.debug(
                () -> format(
                    "%s processing uploaded commit notification response: bcc [%s], cc [%s], search nodes eligible for removal %s, "
                        + "BCCs reported in use %s, BCC dependencies of the notified commit %s",
                    shardId,
                    bccNotificationGeneration,
                    commitNotificationGeneration,
                    new TreeSet<>(searchNodes),
                    new TreeSet<>(primaryTermAndGenerationsInUse),
                    new TreeSet<>(notificationCommitBCCDependencies)
                )
            );
            for (BlobReference blobReference : primaryTermAndGenToBlobReference.values()) {
                // we are allowed to shrink the set of search nodes for any generation <= notificationGeneration, since after the
                // notification generation has been refreshed on the search shard, we know that the shard will never add more use of any
                // earlier generations.
                if (blobReference.getPrimaryTermAndGeneration().generation() <= bccNotificationGeneration
                    && primaryTermAndGenerationsInUse.contains(blobReference.getPrimaryTermAndGeneration()) == false) {
                    // remove nodes from the search nodes set. Any search shard registered during initialization will be left until it
                    // starts responding.
                    blobReference.removeSearchNodes(searchNodes, bccNotificationGeneration, notificationCommitBCCDependencies);
                }
            }
        }

        /**
         * Explains, for every tracked BCC blob of this shard, what currently keeps it alive. Meant for diagnostics of blobs that are
         * retained longer than expected.
         */
        String describeBlobRetention() {
            final var blobs = List.copyOf(primaryTermAndGenToBlobReference.values());
            final var latestUploaded = latestUploadedBcc;
            final var latestCommitReferences = latestUploaded == null
                ? null
                : commitReferencesInfos.get(latestUploaded.lastCompoundCommit().primaryTermAndGeneration());
            final var sb = new StringBuilder();
            sb.append(shardId)
                .append(" latestUploadedBcc=")
                .append(latestUploaded == null ? null : latestUploaded.primaryTermAndGeneration())
                .append(" latestCommitReferencedBCCs=")
                .append(latestCommitReferences == null ? null : new TreeSet<>(latestCommitReferences.referencedBCCs()))
                .append(" uploadedGenerationNotified=")
                .append(uploadedGenerationNotified.get());
            blobs.stream()
                .sorted(Comparator.comparing(BlobReference::getPrimaryTermAndGeneration))
                .forEach(blob -> sb.append("\n  ").append(blob.describeRetention(blobs)));
            return sb.toString();
        }

        /**
         * Collects all the search nodes that retain commits for this shard into a set.
         */
        private Set<String> getAllSearchNodesRetainingCommits() {
            return primaryTermAndGenToBlobReference.values()
                .stream()
                .map(blobReference -> blobReference.searchNodesRef.get())
                .filter(Objects::nonNull)
                .flatMap(nodes -> nodes.stream())
                .collect(Collectors.toSet());
        }

        void updateUnpromotableShardAssignedNodes(
            Set<String> currentUnpromotableNodes,
            long bccNotificationGeneration,
            Set<PrimaryTermAndGeneration> generationNotifiedBCCDependencies
        ) {
            for (BlobReference blobReference : primaryTermAndGenToBlobReference.values()) {
                blobReference.retainSearchNodes(currentUnpromotableNodes, bccNotificationGeneration, generationNotifiedBCCDependencies);
            }
        }

        void onRemoveNodesFromCluster(Set<String> removedNodeIds) {
            var bccGenerationAndDependencies = getUploadedNotifiedGenerationAndDependencies();
            logger.debug(
                () -> format(
                    "%s removing nodes %s that left the cluster from tracked blobs, uploaded notified bcc [%s] with dependencies %s",
                    shardId,
                    new TreeSet<>(removedNodeIds),
                    bccGenerationAndDependencies.v1(),
                    new TreeSet<>(bccGenerationAndDependencies.v2())
                )
            );
            for (BlobReference blobReference : primaryTermAndGenToBlobReference.values()) {
                blobReference.removeSearchNodes(removedNodeIds, bccGenerationAndDependencies.v1(), bccGenerationAndDependencies.v2());
            }
        }

        private Tuple<Long, Set<PrimaryTermAndGeneration>> getUploadedNotifiedGenerationAndDependencies() {
            long generationNotified = this.uploadedGenerationNotified.get();
            final long bccGeneration;
            final Set<PrimaryTermAndGeneration> generationNotifiedBCCDependencies;
            if (generationNotified == EMPTY_GENERATION_NOTIFIED_SENTINEL) {
                bccGeneration = generationNotified;
                generationNotifiedBCCDependencies = Set.of();
            } else {
                var commitReferencesInfo = getCommitReferencesInfoForGeneration(generationNotified);
                bccGeneration = commitReferencesInfo.storedInBCC().generation();
                generationNotifiedBCCDependencies = commitReferencesInfo.referencedBCCs();
            }
            return new Tuple<>(bccGeneration, generationNotifiedBCCDependencies);
        }

        /**
         * Registers the given set of 'nodes' in the {@link BlobReference} for the specified 'commitReference'.
         */
        void trackOutstandingUnpromotableShardCommitRef(Set<String> nodes, BlobReference commitReference) {
            boolean success = registerUnpromoteableCommitRefs(nodes, commitReference);
            // it is fine if a newer commit notification removed the registration, since then blobReference cannot be used
            // by search shard readers anymore.
            // Sometimes shard can be deleted (see `isDeleted` flag) before new commit upload message is sent out
            // hence registerUnpromoteableCommitRefs can return false since the BlobReference search node sets has been cleared by the index
            // deletion
            assert success || isDeleted || commitReference.getPrimaryTermAndGeneration().generation() < uploadedGenerationNotified.get();
        }

        /// The newest VBCC that may be handed to a recovering search shard, or `null` if there is none.
        ///
        /// A VBCC that is past the [#maxGenerationToUpload] during relocation must not be handed to a search shard,
        /// which would otherwise read offsets into a blob that is never written.
        ///
        /// While a relocation upload bound listener is installed this falls back to [#getUnpausedMaxPendingUploadBcc].
        /// A recovering search shard then gets a slightly older commit and catches up through the normal notification path.
        ///
        /// Otherwise this returns the current VBCC, or the newest VBCC pending upload if there is no current one.
        ///
        /// The bound is deliberately checked after reading the VBCC, so finding none means no bound applied when the VBCC
        /// was read. The generation sampled by the `markRelocating` of any later handoff is then at or above whatever was
        /// seen, so the bound it pins covers it, including anything appended to that VBCC in the meantime.
        @Nullable
        private VirtualBatchedCompoundCommit getLatestVirtualBccForUnpromotableRecovery() {
            final var virtualBcc = getCurrentVirtualBcc();
            if (virtualBcc != null && relocationUploadBoundListener == null) {
                return virtualBcc;
            }
            return getUnpausedMaxPendingUploadBcc().orElse(null);
        }

        /**
         * Register commit used by unpromotable, returning the commit to use by the unpromotable.
         */
        void registerCommitForUnpromotableRecovery(
            PrimaryTermAndGeneration batchedCompoundGeneration,
            PrimaryTermAndGeneration compoundCommitGeneration,
            String nodeId,
            ActionListener<RegisterCommitResponse> listener
        ) {
            if (isClosed()) {
                // If the shard is concurrently relocated, throwing exception to make search node retry after getting a new cluster state
                throw new ShardNotFoundException(shardId, "shard commit state is " + (relocated ? "relocated" : "closed"));
            }
            // If the indexing shard is not finished initializing from the object store, we are not
            // able to register the commit for recovery. For now, fail the registration request.
            // TODO: we should be able to handle this case by either retrying the registration or keep the
            // registration and run it after the indexing shard is finished initializing.
            // TODO We should force a flush at the end of the indexing shard recovery so that latestUploadedBcc will be non null after
            // shard is initialized (ES-8327)

            // Consider minimum pending generation also available to search, since we are in the process of uploading it and search
            // node may have seen it before we process that the upload succeeded. This is also reasonable, because only timing
            // means it is not yet considered uploaded here.
            // A pending generation above the relocation upload bound is paused and never uploaded by this node. A search
            // shard registering at that generation may have seen a same-term commit uploaded by the relocation target,
            // which must not be treated as available by the relocation source. In that case, the registration then fails
            // with RecoveryCommitTooNewException and is retried against the target.
            Optional<VirtualBatchedCompoundCommit> latestUploading = pendingUploadBccGenerations.values()
                .stream()
                .filter(pending -> pauseUpload(pending.commit().getMaxGeneration()) == false)
                .min(Comparator.comparing(PendingUploadVirtualBatchCompoundCommit::getPrimaryTermAndGeneration))
                .map(PendingUploadVirtualBatchCompoundCommit::commit);
            var latestUploaded = this.latestUploadedBcc;
            if (latestUploaded == null) {
                throw new NoShardAvailableActionException(shardId, "indexing shard is initializing");
            }
            // onOrAfter, but only "on" gets through the next `if` block. The search shard read `compoundCommitGeneration`
            // from the object store, so if the last compound commit of `latestUploading` matches it, then `latestUploading`
            // has already been uploaded even if we have not yet processed the upload completion. "After" is technically
            // possible, e.g. when this primary is relocating and the search shard read a commit uploaded by the relocation
            // target, but the next `if` block then rejects it.
            AbstractBatchedCompoundCommit availableBcc = latestUploading.map(o -> (AbstractBatchedCompoundCommit) o)
                .filter(bcc -> compoundCommitGeneration.onOrAfter(bcc.lastCompoundCommit().primaryTermAndGeneration()))
                .orElse(latestUploaded);

            assert pauseUpload(availableBcc.lastCompoundCommit().primaryTermAndGeneration().generation()) == false
                : "last compound commit ["
                    + availableBcc.lastCompoundCommit().primaryTermAndGeneration().generation()
                    + "] of available bcc ["
                    + availableBcc.primaryTermAndGeneration().generation()
                    + "] from unpromotable recovery cannot be higher than maxGenerationToUpload ["
                    + maxGenerationToUpload
                    + "]";

            var availableCommit = availableBcc.lastCompoundCommit();
            if (compoundCommitGeneration.after(availableCommit.primaryTermAndGeneration())) {
                final var error = new RecoveryCommitTooNewException(
                    shardId,
                    "Compound commit "
                        + compoundCommitGeneration
                        + " used for registration is newer than the uploaded compound commit "
                        + availableCommit.toShortDescription()
                        + " in batch "
                        + availableBcc.primaryTermAndGeneration()
                        + " from "
                        + (latestUploading.isEmpty() ? "latest" : "pending")
                        + " uploaded commit"
                );
                final var indexService = indicesService.indexService(shardId.getIndex());
                if (indexService != null) {
                    IndexShard shard = indexService.getShard(shardId.id());
                    final var engine = shard.getEngineOrNull();
                    if (engine instanceof HollowIndexEngine) {
                        // Hollow shards do not flush upon recovery. So it is possible for a search node to have picked up a newer commit
                        // from an isolated primary. In such a case, fail the shard so we reload the latest uploaded commit, which may
                        // contain dirty reads of unacknowledged ingestion operations.
                        shard.failShard(format("%s failing stale hollow indexing shard", shardId), error);
                    }
                }
                throw error;
            }

            registerVirtualBccForUnpromotableRecovery(Set.of(nodeId), availableBcc, listener);
        }

        /// Register the virtual batched compound commit as the commit to use for the unpromotable shard recovery.
        ///
        /// If a VBCC eligible for unpromotable recovery exists at the time this method is called (see
        /// [#getLatestVirtualBccForUnpromotableRecovery()]), then the latest appended commit of that VBCC is retrieved to compute a
        /// list of referenced BCCs to retain during the recovery. The method then tries to register the `nodeId` for every referenced
        /// BCC (using [#registerUnpromoteableCommitRefs(Set, BlobReference)]). If that works a registration response is returned to the
        /// listener, with the latest uploaded BCC term/generation and a compound commit to use from the VBCC. Otherwise the method
        /// retries.
        ///
        /// @param nodeIds      a set containing the search shard's node id
        /// @param availableBcc a commit that is uploaded/available, but not necessarily yet in latestUploadedBcc
        /// @param listener     the listener to receive the [RegisterCommitResponse]
        private void registerVirtualBccForUnpromotableRecovery(
            Set<String> nodeIds,
            AbstractBatchedCompoundCommit availableBcc,
            ActionListener<RegisterCommitResponse> listener
        ) {
            while (true) {
                var virtual = getLatestVirtualBccForUnpromotableRecovery();
                if (virtual == null || isClosed()) {
                    break;
                }
                final var virtualPrimaryTermAndGeneration = virtual.getPrimaryTermAndGeneration();
                final var virtualPendingCompoundCommit = virtual.getLastPendingCompoundCommit();
                final var virtualCompoundCommit = virtualPendingCompoundCommit.getStatelessCompoundCommit();

                // See getLatestVirtualBccForUnpromotableRecovery
                assert pauseUpload(virtualPendingCompoundCommit.getGeneration()) == false
                    : shardId
                        + " provided unpromotable recovery registration vbcc "
                        + virtualPendingCompoundCommit.getGeneration()
                        + " greater than maxGenerationToUpload="
                        + maxGenerationToUpload;

                var referencedPrimaryTermAndGenerations = BatchedCompoundCommit.computeReferencedBCCGenerations(virtualCompoundCommit)
                    .stream()
                    // Exclude the virtual compound commit that is pending upload from the list of referenced BCC term/generations because:
                    // - it does not exist in the object store yet (and therefore does not need to be retained for deletion)
                    // - the search shard will be registered against this virtual compound commit the next time a new commit notification
                    // is sent (see trackOutstandingUnpromotableShardCommitRef in sendNewUploadedCommitNotificationAndFetchInUseCommits)
                    .filter(primaryTermAndGeneration -> primaryTermAndGeneration.before(virtualPrimaryTermAndGeneration))
                    .collect(Collectors.toSet());
                if (registerForUnpromotableRecovery(referencedPrimaryTermAndGenerations, nodeIds)) {
                    var maxSeqNo = virtualPendingCompoundCommit.getMaxSeqNo();
                    var response = new RegisterCommitResponse(
                        PrimaryTermAndGeneration.max(latestUploadedBcc.primaryTermAndGeneration(), availableBcc.primaryTermAndGeneration()),
                        virtualCompoundCommit
                    );
                    addGlobalCheckpointListener(
                        addGlobalCheckpointListenerFunction,
                        triggerTranslogReplicator,
                        maxSeqNo,
                        listener.map(ignored -> response)
                    );
                    return;
                }
            }
            // fall back to the last uploaded BCC if VBCC do not exist yet
            registerLastUploadedBccForUnpromotableRecovery(nodeIds, availableBcc, listener);
        }

        /**
         * Register the last uploaded batched compound commit as the commit to use for the unpromotable shard recovery.
         *
         * @param nodeIds      a set containing the search shard's node id
         * @param availableBcc a commit that is uploaded/available, but not necessarily yet in latestUploadedBcc
         * @param listener     the listener to receive the {@link RegisterCommitResponse}
         */
        private void registerLastUploadedBccForUnpromotableRecovery(
            Set<String> nodeIds,
            AbstractBatchedCompoundCommit availableBcc,
            ActionListener<RegisterCommitResponse> listener
        ) {
            assert availableBcc != null;
            ActionListener.completeWith(listener, () -> {
                AbstractBatchedCompoundCommit latest = availableBcc;
                long previousGenerationUploaded = -1L;
                do {
                    if (isClosed()) {
                        break;
                    }
                    assert latest.primaryTermAndGeneration().generation() > 0
                        : latest.lastCompoundCommit().shardId() + " " + latest.primaryTermAndGeneration();
                    assert latest.primaryTermAndGeneration().generation() > previousGenerationUploaded
                        : latest.lastCompoundCommit().shardId()
                            + " "
                            + latest.primaryTermAndGeneration()
                            + " gen <= "
                            + previousGenerationUploaded;
                    assert latest.primaryTermAndGeneration().primaryTerm() == allocationPrimaryTerm
                        || latest.lastCompoundCommit()
                            .primaryTermAndGeneration()
                            .equals(new PrimaryTermAndGeneration(recoveredPrimaryTerm, recoveredGeneration))
                        : latest.lastCompoundCommit().shardId()
                            + " unexpected BCC "
                            + latest.primaryTermAndGeneration()
                            + " with last CC "
                            + latest.lastCompoundCommit().primaryTermAndGeneration()
                            + " vs "
                            + allocationPrimaryTerm
                            + " or "
                            + recoveredPrimaryTerm
                            + " "
                            + recoveredGeneration;

                    var referencedPrimaryTermAndGenerations = BatchedCompoundCommit.computeReferencedBCCGenerations(
                        latest.lastCompoundCommit()
                    );
                    if (registerForUnpromotableRecovery(referencedPrimaryTermAndGenerations, nodeIds)) {
                        return new RegisterCommitResponse(latest.primaryTermAndGeneration(), latest.lastCompoundCommit());
                    }
                    previousGenerationUploaded = latest.primaryTermAndGeneration().generation();
                } while ((latest = this.latestUploadedBcc) != null);
                throw new NoShardAvailableActionException(shardId, "Indexing shard is closed");
            });
        }

        private boolean registerForUnpromotableRecovery(Set<PrimaryTermAndGeneration> primaryTermAndGenerations, Set<String> nodeIds) {
            assert nodeIds != null && nodeIds.size() == 1;
            Set<PrimaryTermAndGeneration> registeredBlobs = Sets.newHashSetWithExpectedSize(primaryTermAndGenToBlobReference.size());
            // Pessimistically register all the available blobs as used by the joining node.
            // This helps to transfer open PITs between search nodes and once the unpromotable shard is started and responds to the
            // first new commit notification, the unused BCCs would be released and potentially deleted.
            for (BlobReference blobReference : primaryTermAndGenToBlobReference.values()) {
                if (registerUnpromoteableCommitRefs(nodeIds, blobReference)) {
                    // it is ok to register a search shard against the BlobReference here even if it fails afterward for the other
                    // references: the next new commit notification will register all search shards and remove stale references.
                    assert blobReference.isExternalReadersClosed() == false;
                    registeredBlobs.add(blobReference.getPrimaryTermAndGeneration());
                } else {
                    logger.info(
                        "unable to lock down {} out of {} for blob {}",
                        blobReference.getPrimaryTermAndGeneration(),
                        primaryTermAndGenerations,
                        blobReference
                    );
                }
            }
            return registeredBlobs.containsAll(primaryTermAndGenerations);
        }

        /**
         * Adds the given 'nodes' to the {@link BlobReference} for 'compoundCommit'.
         */
        boolean registerUnpromoteableCommitRefs(Set<String> nodes, BlobReference compoundCommit) {
            Set<String> result = compoundCommit.addSearchNodes(nodes);
            return result != null;
        }

        @Override
        public void onLocalReaderClosed(long bccHoldingClosedCommit, Set<PrimaryTermAndGeneration> remainingReferencedBCCs) {
            for (BlobReference blobReference : primaryTermAndGenToBlobReference.values()) {
                if (remainingReferencedBCCs.contains(blobReference.getPrimaryTermAndGeneration()) == false
                    // Ensure that we don't close the latest reference when we've populated the blob reference but the local reader hasn't
                    // opened yet, meaning that's not part of the remainingReferencedBCCs
                    && blobReference.getPrimaryTermAndGeneration().generation() <= bccHoldingClosedCommit) {
                    blobReference.closedLocalReaders();
                }
            }
        }

        /// Returns the location of the file in the latest uploaded (or pending upload) blob storing it, which new commits reference, or
        /// `null` if the file is not stored in any blob. See [CommitAndBlobLocation#latestBlobLocation].
        @Nullable
        private BlobLocation latestBlobLocation(String fileName) {
            final var commitAndBlobLocation = blobLocations.get(fileName);
            return commitAndBlobLocation != null ? commitAndBlobLocation.latestBlobLocation() : null;
        }

        /// Returns the length in bytes of the given blob of the shard, or [CompactingGenerationalFilesCopyPolicy#UNKNOWN_BLOB_LENGTH]
        /// if the blob is not tracked or its length is not known, as for the blobs found in the object store when the shard was recovered.
        private long blobLength(PrimaryTermAndGeneration blob) {
            final var blobReference = primaryTermAndGenToBlobReference.get(blob);
            return blobReference != null ? blobReference.blobLength() : CompactingGenerationalFilesCopyPolicy.UNKNOWN_BLOB_LENGTH;
        }

        private void onGenerationalFileDeletion(String filename) {
            assert StatelessCompoundCommit.isGenerationalFile(filename) : filename + " is not a generational file";
            logger.trace(() -> format("%s deleted generational file [%s]", shardId, filename));
            var blobLocation = blobLocations.get(filename);
            if (blobLocation != null) { // can be null if the generation file was never commited
                assert blobLocation.blobReference != null;
                blobLocation.blobReference().removeGenerationalFileRef(filename);
            }
        }

        /**
         * A ref counted instance representing a (BCC) blob reference to the object store.
         */
        final class BlobReference extends AbstractRefCounted {
            private final PrimaryTermAndGeneration primaryTermAndGeneration;
            /// The length of the blob in bytes, or [CompactingGenerationalFilesCopyPolicy#UNKNOWN_BLOB_LENGTH] if it is not known
            private final long blobLength;
            private final Set<PrimaryTermAndGeneration> includedCommitGenerations;
            private final Set<String> internalFiles;
            private volatile Set<BlobReference> references;
            private final AtomicBoolean readersClosed = new AtomicBoolean();
            /**
             * Set to track the commits that are opened locally by Lucene.
             * <ol>
             *     <li>Initially created with all the includedCommitGenerations that represent the CCs stored in this BCC.</li>
             *     <li> When a commit included in this BCC is locally deleted by Lucene.
             *     {@link #removeLocalCommitRef(PrimaryTermAndGeneration)} is called and the deleted element is removed from the set.
             *     </li>
             *     <li>{@link #removeAllLocalCommitsRefs()} can be called concurrently when the index is deleted,
             *     therefore we should take into account that multiple threads can compete to mark this BCC as locally deleted.</li>
             *     <li> When localCommitsRef is empty, using getAndUpdate (since AtomicReference uses == for equality checks)
             *     set the reference to null.When the Thread is able to successfully do the CAS operation from Set.of() -> null we decRef
             *     this instance and the referenced instances.
             *     </li>
             * </ol>
             */
            private final AtomicReference<Set<PrimaryTermAndGeneration>> localCommitsRef;
            /**
             * Set of search node-ids using the commit. The lifecycle of entries is like this:
             * 1. Initially created at instantiation on recovery or commit created - with an empty set.
             * 2. Add to set of nodes before sending commit notification, when search shard registers during its initialization,
             *    and when an indexing shard relocates. Only these actions add to the set of node ids.
             * 3. Remove from set of nodes when receiving commit notification response.
             * 4. Remove from set of nodes when a new cluster state indicates a search shard is no longer allocated.
             * 5. When nodes is empty, using getAndUpdate to atomically set the reference to null.
             *    When successful this dec-refs the BlobReference's external reader ref-count.
             */
            private final AtomicReference<Set<String>> searchNodesRef;

            /**
             * Set to track the generational files that are stored in this blob and are opened locally by Lucene.
             * Generational files may be copied to new blobs referencing it, but the index nodes use the first blob where they were stored
             * (this can be the blob where the file was included for the first time or, after a recovery, the blob the recovered commit
             * references for the file) until the file is deleted by Lucene. Hence, this set only contains new generational files (not
             * copied generational files) or, after a recovery, the generational files of the recovered commit that are stored in this
             * blob.
             */
            private final Set<String> trackedGenerationalFiles;
            /**
             * Reference that tracks the generational files that are not deleted yet
             * <ol>
             *     <li>Initially created with all the {@link #trackedGenerationalFiles} that represent
             *     the generational files must be tracked in this blob or {@code null} (the terminal state)
             *     when the blob does not contain any generational files.
             *     </li>
             *     <li> When a generational file included in this BCC is locally deleted by Lucene;
             *     {@link #removeGenerationalFileRef(String)} is called and the deleted generational file is removed from the set.
             *     </li>
             *     <li>{@link #removeAllGenerationalFilesRefs()}} can be called concurrently when the index is deleted,
             *     therefore we should take into account that multiple threads can compete to mark
             *     generational files as locally deleted.</li>
             *     <li> When generationalFilesRef is empty, using getAndUpdate (since AtomicReference uses == for equality checks)
             *     set the reference to null.When the Thread is able to successfully do the CAS operation from Set.of() -> null we decRef
             *     this instance and the referenced instances.
             *     </li>
             * </ol>
             */
            private final AtomicReference<Set<String>> generationalFilesRef;

            BlobReference(
                PrimaryTermAndGeneration primaryTermAndGeneration,
                long blobLength,
                Set<String> internalFiles,
                Set<BlobReference> references,
                Set<PrimaryTermAndGeneration> includedCommitGenerations,
                Set<String> trackedGenerationalFiles
            ) {
                this(
                    primaryTermAndGeneration,
                    blobLength,
                    internalFiles,
                    references,
                    includedCommitGenerations,
                    trackedGenerationalFiles,
                    Set.of()
                );
            }

            BlobReference(
                PrimaryTermAndGeneration primaryTermAndGeneration,
                long blobLength,
                Set<String> internalFiles,
                Set<BlobReference> references,
                Set<PrimaryTermAndGeneration> includedCommitGenerations,
                Set<String> trackedGenerationalFiles,
                Set<String> searchNodes
            ) {
                assert blobLength > 0L || blobLength == CompactingGenerationalFilesCopyPolicy.UNKNOWN_BLOB_LENGTH : blobLength;
                this.primaryTermAndGeneration = primaryTermAndGeneration;
                this.blobLength = blobLength;
                this.internalFiles = Set.copyOf(internalFiles);
                this.references = references;
                this.includedCommitGenerations = Set.copyOf(includedCommitGenerations);
                this.localCommitsRef = new AtomicReference<>(Set.copyOf(includedCommitGenerations));
                this.trackedGenerationalFiles = Set.copyOf(trackedGenerationalFiles);
                searchNodesRef = new AtomicReference<>(searchNodes);
                // we both decRef closedLocalReaders, closedExternalReaders and removeGenerationalFileRef,
                // hence the extra incRefs (in addition to the 1 ref given by AbstractRefCounted constructor)
                this.incRef();
                this.incRef();
                if (trackedGenerationalFiles.isEmpty() == false) {
                    logger.trace(
                        () -> format(
                            format(
                                "%s blob reference for %s is tracking generational files %s",
                                shardId,
                                primaryTermAndGeneration,
                                trackedGenerationalFiles
                            )
                        )
                    );
                    this.generationalFilesRef = new AtomicReference<>(this.trackedGenerationalFiles);
                    this.incRef();
                } else {
                    this.generationalFilesRef = new AtomicReference<>(null);
                }
                // incRef dependencies only once since we're only tracking dependencies for Lucene local deletions
                references.forEach(AbstractRefCounted::incRef);
            }

            public PrimaryTermAndGeneration getPrimaryTermAndGeneration() {
                return primaryTermAndGeneration;
            }

            long blobLength() {
                return blobLength;
            }

            public void closedLocalReaders() {
                // be idempotent.
                if (readersClosed.compareAndSet(false, true)) {
                    logger.trace(() -> format("%s closed local reader %s", shardId, primaryTermAndGeneration));
                    decRef();
                }
            }

            void removeAllGenerationalFilesRefs() {
                removeGenerationalFileRefsAndMaybeDecRef(trackedGenerationalFiles);
            }

            void removeGenerationalFileRef(String generationalFileName) {
                assert trackedGenerationalFiles.isEmpty() == false;
                removeGenerationalFileRefsAndMaybeDecRef(Set.of(generationalFileName));
            }

            private void removeGenerationalFileRefsAndMaybeDecRef(Set<String> deletedGenerationalFileNames) {
                var remainingGenerationalFileRefs = generationalFilesRef.accumulateAndGet(
                    deletedGenerationalFileNames,
                    (existing, update) -> {
                        if (existing == null) {
                            // null is the terminal state
                            return null;
                        }
                        return Sets.difference(existing, deletedGenerationalFileNames);
                    }
                );
                if (remainingGenerationalFileRefs != null && remainingGenerationalFileRefs.isEmpty()) {
                    var previousGenerationalFileRefs = generationalFilesRef.getAndUpdate(existing -> null);
                    assert previousGenerationalFileRefs == null || previousGenerationalFileRefs.isEmpty();
                    if (previousGenerationalFileRefs != null) {
                        logger.trace(
                            () -> format("%s all containing generational files deleted for %s", shardId, primaryTermAndGeneration)
                        );
                        decRef();
                    }
                }
            }

            void removeAllLocalCommitsRefs() {
                removeLocalCommitRefsAndMaybeMarkAsLocallyDeleted(includedCommitGenerations);
            }

            void removeLocalCommitRef(PrimaryTermAndGeneration primaryTermAndGeneration) {
                removeLocalCommitRefsAndMaybeMarkAsLocallyDeleted(Set.of(primaryTermAndGeneration));
            }

            private void removeLocalCommitRefsAndMaybeMarkAsLocallyDeleted(Set<PrimaryTermAndGeneration> deletedCommits) {
                var remainingLocalCommits = localCommitsRef.accumulateAndGet(deletedCommits, (existing, update) -> {
                    if (existing == null) {
                        // null is the terminal state
                        return null;
                    }
                    return Sets.difference(existing, deletedCommits);
                });

                if (remainingLocalCommits != null && remainingLocalCommits.isEmpty()) {
                    var previousUsedLocalCommits = localCommitsRef.getAndUpdate(existing -> null);
                    if (previousUsedLocalCommits != null && previousUsedLocalCommits.isEmpty()) {
                        assert references != null : references;
                        logger.trace(
                            () -> format(
                                "%s locally deleted %s, also releases %s",
                                shardId,
                                primaryTermAndGeneration,
                                references.stream().map(BlobReference::getPrimaryTermAndGeneration).sorted().toList()
                            )
                        );
                        references.forEach(AbstractRefCounted::decRef);
                        decRef();
                        // We set references to null, in order to allow any closed referenced BlobReferences to be garbage collected.
                        references = null;
                    }
                }
            }

            /**
             * Decref the blob reference if it is no longer used by any search nodes and the latest notified generation is newer.
             * The blob reference may be removed and released if the decref releases the last refcount.
             */
            private void closedExternalReadersIfNoSearchNodesRemain(
                Set<String> remainingSearchNodes,
                long bccNotificationGeneration,
                Set<PrimaryTermAndGeneration> notificationGenerationBCCDependencies
            ) {
                if (remainingSearchNodes != null && remainingSearchNodes.isEmpty()
                // only mark it closed for readers if it is not the newest commit, since we want a new search shard to be able to use at
                // least that commit (relevant only in case there are no search shards currently).
                    && bccNotificationGeneration > primaryTermAndGeneration.generation()
                    // This prevents closing the external readers reference for a blob when the notificationGeneration
                    // commit uses files from a prior BCC reference, and no search nodes are available
                    // (e.g., when all replicas are down due to a transient issue)
                    && notificationGenerationBCCDependencies.contains(primaryTermAndGeneration) == false) {
                    final Set<String> previousSearchNodes = searchNodesRef.getAndUpdate(existing -> {
                        if (existing == null) {
                            // a concurrent thread already updated it to null. that's ok. assume the other thread handles it
                            return null;
                        } else if (existing.isEmpty()) {
                            // This thread successfully updates it to null and must close the external readers afterwards
                            return null;
                        } else {
                            // Some other thread updates the set to something else, that's ok. do nothing in this case
                            return existing;
                        }
                    });
                    if (previousSearchNodes != null && previousSearchNodes.isEmpty()) {
                        assert searchNodesRef.get() == null;
                        logger.trace(() -> Strings.format("[%s] closing external readers [%s]", shardId, primaryTermAndGeneration));
                        decRef();
                    }
                }
            }

            public boolean isExternalReadersClosed() {
                return searchNodesRef.get() == null;
            }

            /**
             * Add given nodeIds to the search nodes set unless the set is already a null, in which case a null is returned.
             * @param searchNodes The search nodeIds to be added as part of the search nodes tracking.
             * @return The unified set of search nodes after merging the given {@code searchNodes} or {@code null} if the
             * set of search nodes is already null. When it returns {@code null}, it means the reference for external readers
             * is already closed, see also {@link BlobReference#isExternalReadersClosed}.
             */
            @Nullable
            public Set<String> addSearchNodes(Set<String> searchNodes) {
                return updateSearchNodes(searchNodes, Sets::union);
            }

            /**
             * Remove the nodeIds from the search nodes set. It may mark the external readers to be closed if the result set is empty.
             */
            public void removeSearchNodes(
                Set<String> searchNodes,
                long bccNotificationGeneration,
                Set<PrimaryTermAndGeneration> notificationGenerationDependencies
            ) {
                Set<String> remainingSearchNodes = updateSearchNodes(searchNodes, Sets::difference);
                closedExternalReadersIfNoSearchNodesRemain(
                    remainingSearchNodes,
                    bccNotificationGeneration,
                    notificationGenerationDependencies
                );
            }

            /**
             * Retain the nodeIds in the search nodes set. It may mark the external readers to be closed if the result set is empty.
             */
            public void retainSearchNodes(
                Set<String> searchNodes,
                long bccNotificationGeneration,
                Set<PrimaryTermAndGeneration> notificationGenerationBCCDependencies
            ) {
                Set<String> remainingSearchNodes = updateSearchNodes(searchNodes, Sets::intersection);
                closedExternalReadersIfNoSearchNodesRemain(
                    remainingSearchNodes,
                    bccNotificationGeneration,
                    notificationGenerationBCCDependencies
                );
            }

            /**
             * Applies the updateFunc to (existing, searchNodes), updating the tracked list of search nodes using this blob.
             * @return the updated search node set reading from this blob/commit.
             */
            @Nullable
            private Set<String> updateSearchNodes(Set<String> searchNodes, BinaryOperator<Set<String>> updateFunc) {
                return searchNodesRef.accumulateAndGet(searchNodes, (existing, update) -> {
                    if (existing == null) {
                        return null; // null is the final state that can no longer change
                    }
                    return updateFunc.apply(existing, update);
                });
            }

            @Override
            protected void closeInternal() {
                // If deferredStaleBlobDeletions is non-null, the shard is relocating and blob deletion should be deferred
                final var deferred = deferredStaleBlobDeletions.accumulateAndGet(null, (existing, ignored) -> {
                    if (existing == null) {
                        return null;
                    }
                    return CollectionUtils.appendToCopyNoNullElements(existing, this);
                });

                if (deferred != null) {
                    logger.trace(() -> format("[%s] deferring stale blob deletion for %s", shardId, primaryTermAndGeneration));
                    return;
                }

                // Do not clear resources if the shard is closed but not deleted
                if (isClosed() && isDeletingIndex == false) {
                    return;
                }
                // The shard is either NOT closed or the index is being deleted (which implies shard closed)
                // It is possible that the shard closes right after the above check. Such a request is surely
                // received _before_ the shard is marked as closed so that it is OK to proceed.
                clearResources();
            }

            private void clearResources() {
                logger.trace(() -> format("%s cleared all references to %s", shardId, primaryTermAndGeneration));
                final BlobReference released = this;
                internalFiles.forEach(fileName -> {
                    blobLocations.compute(fileName, (file, commitAndBlobLocation) -> {
                        var existing = commitAndBlobLocation.blobReference();
                        if (released != existing) {
                            assert StatelessCompoundCommit.isGenerationalFile(file) : file;
                            assert released.primaryTermAndGeneration.generation() > existing.primaryTermAndGeneration.generation()
                                : fileName + ':' + released + " vs " + existing;
                            logger.trace(
                                "not removing [{}] -> [{}] in [{}]",
                                fileName,
                                existing.primaryTermAndGeneration,
                                released.primaryTermAndGeneration
                            );
                            return commitAndBlobLocation;
                        }
                        logger.trace("removing [{}] -> [{}]", fileName, released.primaryTermAndGeneration);
                        return null;
                    });
                });
                includedCommitGenerations.forEach(commitPrimaryTermAndGeneration -> {
                    var commitReferencesInfo = commitReferencesInfos.remove(commitPrimaryTermAndGeneration);
                    assert commitReferencesInfo != null : commitPrimaryTermAndGeneration + " " + commitReferencesInfos;
                });

                commitCleaner.deleteCommit(new StaleCompoundCommit(shardId, primaryTermAndGeneration, allocationPrimaryTerm));
                var removed = primaryTermAndGenToBlobReference.remove(primaryTermAndGeneration);
                assert removed == this;
            }

            @Override
            public boolean equals(Object o) {
                if (this == o) return true;
                if (o == null || getClass() != o.getClass()) return false;
                BlobReference that = (BlobReference) o;
                return Objects.equals(primaryTermAndGeneration, that.primaryTermAndGeneration);
            }

            @Override
            public int hashCode() {
                return Objects.hash(primaryTermAndGeneration);
            }

            @Override
            public String toString() {
                final Set<String> searchNodes = searchNodesRef.get();
                final boolean externalReaderClosed = searchNodes == null;
                return "Batched compound commit blob "
                    + primaryTermAndGeneration
                    + " ["
                    + localCommitsRef.get()
                    + ","
                    + readersClosed.get()
                    + ","
                    + externalReaderClosed
                    + (externalReaderClosed ? "" : "=" + searchNodes)
                    + ","
                    + refCount()
                    + "]";
            }

            /**
             * Explains everything that currently keeps this blob alive. The blob is deleted once its ref count drops to zero, and the
             * ref count is held by: the local Lucene commits stored in it (localCommitsRemaining), the local readers
             * (localReadersClosed), the search nodes (searchNodes, CLOSED once released), the generational files it tracks
             * (generationalFilesRemaining), and by the blobs that depend on it (referencedByBlobs).
             *
             * @param allBlobs all the blobs tracked for this shard, used to find the blobs depending on this one
             */
            String describeRetention(Collection<BlobReference> allBlobs) {
                final var localCommits = localCommitsRef.get();
                final var searchNodes = searchNodesRef.get();
                final var generationalFiles = generationalFilesRef.get();
                final var dependsOn = references;
                final var referencedBy = allBlobs.stream().filter(other -> other != this).filter(other -> {
                    final var otherReferences = other.references;
                    return otherReferences != null && otherReferences.contains(this);
                }).map(BlobReference::getPrimaryTermAndGeneration).sorted().toList();
                return format(
                    "%s refCount=%s localCommitsRemaining=%s localReadersClosed=%s searchNodes=%s generationalFilesRemaining=%s "
                        + "dependsOn=%s referencedByBlobs=%s",
                    primaryTermAndGeneration,
                    refCount(),
                    localCommits == null ? "RELEASED" : new TreeSet<>(localCommits),
                    readersClosed.get(),
                    searchNodes == null ? "CLOSED" : new TreeSet<>(searchNodes),
                    generationalFiles == null ? "NONE" : new TreeSet<>(generationalFiles),
                    dependsOn == null ? "RELEASED" : dependsOn.stream().map(BlobReference::getPrimaryTermAndGeneration).sorted().toList(),
                    referencedBy
                );
            }
        }

        record CommitReferencesInfo(PrimaryTermAndGeneration storedInBCC, Set<PrimaryTermAndGeneration> referencedBCCs) {
            CommitReferencesInfo {
                assert referencedBCCs.contains(storedInBCC) : referencedBCCs + " do not contain " + storedInBCC;
            }

            boolean referencesBCC(PrimaryTermAndGeneration bcc) {
                return referencedBCCs.contains(bcc);
            }
        }
    }

    private record PendingUploadVirtualBatchCompoundCommit(VirtualBatchedCompoundCommit commit, long submittedForUploadRelativeMillis) {
        public PrimaryTermAndGeneration getPrimaryTermAndGeneration() {
            return commit.getPrimaryTermAndGeneration();
        }
    }

    /**
     * Updates the search node tracking if any search shards were moved.
     */
    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        try {
            if (event.nodesDelta().removed()) {
                var removedNodeIds = event.nodesDelta().removedNodes().stream().map(node -> node.getId()).collect(Collectors.toSet());
                for (var shardCommitState : shardsCommitsStates.values()) {
                    shardCommitState.onRemoveNodesFromCluster(removedNodeIds);
                }
            }
        } finally {
            waitForClusterStateVersion.notifyVersionProcessed(event.state().version());
        }
    }

    /**
     * Register a listener that is notified after receiving the response of new commit notification.
     * New commit notification is sent for each commit creation when {@code STATELESS_UPLOAD_DELAYED} is enabled.
     * In this case, the commit is not uploaded yet. Hence when the listener is called, the commit is _not_ guaranteed
     * to be persisted.
     *
     * Note that a transport worker may execute the listener, so it should not block (e.g., try to get the engine which may be reset).
     */
    public void registerCommitNotificationSuccessListener(ShardId shardId, Consumer<Long> listener) {
        var previous = commitNotificationSuccessListeners.put(shardId, listener);
        // For now only the LiveVersionMapArchive uses this
        assert previous == null;
    }

    public void unregisterCommitNotificationSuccessListener(ShardId shardId) {
        var removed = commitNotificationSuccessListeners.remove(shardId);
        assert removed != null;
    }

    /**
     *
     * @param shardId the shard id to register for
     * @param nodeId the nodeId using the commit
     * @param state the cluster state already applied on this node, but possibly not handled in this object yet.
     * @param listener notified when available.
     */
    public void registerCommitForUnpromotableRecovery(
        PrimaryTermAndGeneration batchedCompoundGeneration,
        PrimaryTermAndGeneration compoundCommitGeneration,
        ShardId shardId,
        String nodeId,
        ClusterState state,
        ActionListener<RegisterCommitResponse> listener
    ) {
        // todo: assert clusterStateVersion <= clusterService.state().version();
        waitForClusterStateProcessed(state.version(), ActionRunnable.wrap(listener, (l) -> {
            var shardCommitsState = getSafe(shardsCommitsStates, shardId);
            shardCommitsState.registerCommitForUnpromotableRecovery(
                batchedCompoundGeneration,
                compoundCommitGeneration,
                nodeId,
                l.map(registrationResponse -> {
                    if (Assertions.ENABLED) {
                        assert registrationResponse.getCompoundCommit() != null;
                        var cc = registrationResponse.getCompoundCommit().primaryTermAndGeneration();
                        assert cc.onOrAfter(compoundCommitGeneration) : cc + " < " + compoundCommitGeneration;
                        var bcc = registrationResponse.getLatestUploadedBatchedCompoundCommitTermAndGen();
                        assert batchedCompoundGeneration == null || bcc.onOrAfter(batchedCompoundGeneration)
                            : bcc + " < " + batchedCompoundGeneration;
                    }
                    return registrationResponse;
                })
            );
        }));
    }

    /// The locations of a commit file in the blob store.
    ///
    /// @param blobReference       the blob storing the file at `blobLocation`
    /// @param blobLocation        the location this node reads the file from, which is the first location the file was uploaded at. The
    ///                            blob storing it tracks the file until Lucene deletes it locally (see
    ///                            [ShardCommitState.BlobReference#trackedGenerationalFiles]), as readers keep using the file after that.
    /// @param latestBlobReference the blob storing the file at `latestBlobLocation`
    /// @param latestBlobLocation  the location of the file in the latest uploaded blob storing it. New commits reference the file at this
    ///                            location, so that the copy of a generational file made by a later batched compound commit (see
    ///                            [GenerationalFilesCopyPolicy]) is the one that nodes recovering those commits read, and the blob at
    ///                            `blobLocation` can be deleted once nothing on this node uses it.
    private record CommitAndBlobLocation(
        ShardCommitState.BlobReference blobReference,
        BlobLocation blobLocation,
        ShardCommitState.BlobReference latestBlobReference,
        BlobLocation latestBlobLocation
    ) {
        CommitAndBlobLocation(ShardCommitState.BlobReference blobReference, BlobLocation blobLocation) {
            this(blobReference, blobLocation, blobReference, blobLocation);
        }

        CommitAndBlobLocation {
            assert blobReference != null && blobLocation != null : blobReference + ":" + blobLocation;
            assert latestBlobReference != null && latestBlobLocation != null : latestBlobReference + ":" + latestBlobLocation;
        }

        CommitAndBlobLocation withLatest(ShardCommitState.BlobReference latestBlobReference, BlobLocation latestBlobLocation) {
            return new CommitAndBlobLocation(blobReference, blobLocation, latestBlobReference, latestBlobLocation);
        }

        @Override
        public String toString() {
            return "CommitAndBlobLocation [blobReference="
                + blobReference
                + ", blobLocation="
                + blobLocation
                + ", latestBlobReference="
                + latestBlobReference
                + ", latestBlobLocation="
                + latestBlobLocation
                + ']';
        }
    }

    public IndexEngineLocalReaderListener getIndexEngineLocalReaderListenerForShard(ShardId shardId) {
        return getSafe(shardsCommitsStates, shardId);
    }

    public CommitBCCResolver getCommitBCCResolverForShard(ShardId shardId) {
        return getSafe(shardsCommitsStates, shardId);
    }

    public ShardLocalCommitsTracker getShardLocalCommitsTracker(ShardId shardId) {
        return getSafe(shardsCommitsStates, shardId).shardLocalCommitsTracker();
    }

    private void waitForClusterStateProcessed(long clusterStateVersion, Runnable whenDone) {
        waitForClusterStateVersion.waitUntilVersion(clusterStateVersion, () -> threadPool.generic().execute(whenDone));
    }

    private static Set<String> generationalFilesOf(Set<String> files) {
        return files.stream().filter(StatelessCompoundCommit::isGenerationalFile).collect(Collectors.toUnmodifiableSet());
    }

    private static boolean assertRecoveredCommitFilesHaveBlobLocations(
        Map<String, BlobLocation> recoveredCommitFiles,
        Map<String, CommitAndBlobLocation> blobLocations
    ) {
        for (var commitFile : recoveredCommitFiles.entrySet()) {
            var commitFileName = commitFile.getKey();
            assert blobLocations.containsKey(commitFileName)
                : "Missing blob location for file ["
                    + commitFile
                    + "] referenced at location ["
                    + commitFile.getValue()
                    + "] in recovered commit";
        }
        return true;
    }

    /**
     * Returns the map of tracked search nodes per commit on the current indexing node.
     *
     * When the indexing shard gets relocated, the map get passed along to the target node via
     * the stateless primary relocation action to the target node which uses
     * {@link StatelessCommitService#setTrackedSearchNodesPerCommitOnRelocationTarget(ShardId, Map)} to make sure that we boostrap
     * the shard on the target node we don't delete blobs that are used for actively executing searches.
     */
    public Map<PrimaryTermAndGeneration, Set<String>> getSearchNodesPerCommit(ShardId shardId) {
        var commitState = getSafe(shardsCommitsStates, shardId);
        return commitState.primaryTermAndGenToBlobReference.entrySet()
            .stream()
            .map(e -> Tuple.tuple(e.getKey(), e.getValue().searchNodesRef.get()))
            .filter(e -> e.v2() != null && e.v2().isEmpty() == false)
            .collect(Collectors.toMap(Tuple::v1, Tuple::v2));
    }

}
