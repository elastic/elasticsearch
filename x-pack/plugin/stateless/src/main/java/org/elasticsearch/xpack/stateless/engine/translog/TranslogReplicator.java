/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine.translog;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.util.LongsRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.RetryableAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateObserver;
import org.elasticsearch.cluster.health.ClusterHealthStatus;
import org.elasticsearch.cluster.health.ClusterShardHealth;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.ProjectStateRegistry;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.OperationListener;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.objectstore.UploadDurationBuckets;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.ToLongFunction;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.core.TimeValue.timeValueMillis;

public class TranslogReplicator extends AbstractLifecycleComponent {

    private static final Logger logger = LogManager.getLogger(TranslogReplicator.class);

    public static final String TRANSLOG_UPLOAD_ATTEMPTS_HISTOGRAM = "es.stateless.translog.upload.attempts.histogram";
    public static final String TRANSLOG_UPLOAD_TOTAL_DURATION_HISTOGRAM = "es.stateless.translog.upload.total_duration.histogram";
    public static final String TRANSLOG_UPLOAD_CONSISTENCY_CHECK_DURATION_HISTOGRAM =
        "es.stateless.translog.upload.consistency_check_duration.histogram";
    public static final String TRANSLOG_UPLOAD_HEDGES_TOTAL = "es.stateless.translog.upload.hedges.total";
    public static final String TRANSLOG_UPLOAD_HEDGES_WON_TOTAL = "es.stateless.translog.upload.hedges_won.total";

    public static final Setting<TimeValue> FLUSH_RETRY_INITIAL_DELAY_SETTING = Setting.timeSetting(
        "stateless.translog.flush.retry.initial_delay",
        timeValueMillis(50),
        timeValueMillis(10),
        Setting.Property.NodeScope
    );

    public static final Setting<TimeValue> FLUSH_INTERVAL_SETTING = Setting.timeSetting(
        "stateless.translog.flush.interval",
        timeValueMillis(200),
        timeValueMillis(10),
        Setting.Property.NodeScope
    );

    public static final Setting<ByteSizeValue> FLUSH_SIZE_SETTING = Setting.byteSizeSetting(
        "stateless.translog.flush_size",
        ByteSizeValue.ofMb(16),
        ByteSizeValue.ofBytes(0),
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Setting.Property.NodeScope
    );

    /// Time to wait for the first translog-upload try to complete before firing the exact same translog upload (i.e., hedge upload)
    /// request in parallel to the first. The delay is measured from the moment the first upload's blob write actually starts (i.e., after
    /// any time the upload spent queued behind other translog uploads in the object store service) so that the hedge covers a slow object
    /// store write rather than queueing. For a specific translog upload, we only fire at most one hedge upload (irrespectively of the
    /// total tries needed for the translog to be uploaded).
    /// If it is set to a negative value, hedge uploads are disabled.
    public static final Setting<TimeValue> UPLOAD_HEDGE_DELAY_SETTING = Setting.timeSetting(
        "stateless.translog.upload.hedge_delay",
        TimeValue.MINUS_ONE,
        TimeValue.MINUS_ONE,
        Setting.Property.NodeScope
    );

    private volatile BigArrays bigArrays = BigArrays.NON_RECYCLING_INSTANCE;
    private final ObjectStoreService objectStoreService;
    private final StatelessClusterConsistencyService consistencyService;
    private final ToLongFunction<ShardId> currentPrimaryTerm;
    private final boolean supportsMultipleProjects;
    private final ThreadPool threadPool;
    private final Executor executor;
    private final Object generateFlushLock = new Object();
    private final AtomicReference<NodeTranslogBuffer> currentBuffer = new AtomicReference<>();
    private final NodeSyncState nodeState = new NodeSyncState();
    private final ConcurrentHashMap<ShardId, ShardSyncState> shardSyncStates = new ConcurrentHashMap<>();
    private final AtomicBoolean isOpen = new AtomicBoolean(true);
    private final TimeValue flushRetryInitialDelay;
    private final TimeValue flushInterval;
    private final ByteSizeValue flushSizeThreshold;
    private final TimeValue uploadHedgeDelay;
    private final LongHistogram translogUploadAttemptsHistogram;
    private final LongHistogram translogUploadTotalDurationHistogram;
    private final LongHistogram translogUploadConsistencyCheckDurationHistogram;
    private final LongCounter translogUploadHedgesCounter;
    private final LongCounter translogUploadHedgesWonCounter;

    public TranslogReplicator(
        final ThreadPool threadPool,
        final Settings settings,
        final ObjectStoreService objectStoreService,
        final StatelessClusterConsistencyService consistencyService,
        final boolean supportsMultipleProjects
    ) {
        this(threadPool, settings, objectStoreService, consistencyService, supportsMultipleProjects, MeterRegistry.NOOP);
    }

    public TranslogReplicator(
        final ThreadPool threadPool,
        final Settings settings,
        final ObjectStoreService objectStoreService,
        final StatelessClusterConsistencyService consistencyService,
        final boolean supportsMultipleProjects,
        final MeterRegistry meterRegistry
    ) {
        this(threadPool, settings, objectStoreService, consistencyService, supportsMultipleProjects, shardId -> {
            final Metadata metadata = consistencyService.state().metadata();
            IndexMetadata index = metadata.lookupProject(shardId.getIndex()).map(pm -> pm.index(shardId.getIndex())).orElse(null);
            if (index == null) {
                return Long.MIN_VALUE;
            }
            return index.primaryTerm(shardId.getId());
        }, meterRegistry);
    }

    public TranslogReplicator(
        final ThreadPool threadPool,
        final Settings settings,
        final ObjectStoreService objectStoreService,
        final StatelessClusterConsistencyService consistencyService,
        final boolean supportsMultipleProjects,
        final ToLongFunction<ShardId> currentPrimaryTerm
    ) {
        this(
            threadPool,
            settings,
            objectStoreService,
            consistencyService,
            supportsMultipleProjects,
            currentPrimaryTerm,
            MeterRegistry.NOOP
        );
    }

    public TranslogReplicator(
        final ThreadPool threadPool,
        final Settings settings,
        final ObjectStoreService objectStoreService,
        final StatelessClusterConsistencyService consistencyService,
        final boolean supportsMultipleProjects,
        final ToLongFunction<ShardId> currentPrimaryTerm,
        final MeterRegistry meterRegistry
    ) {
        this.threadPool = threadPool;
        this.executor = threadPool.generic();
        this.objectStoreService = objectStoreService;
        this.flushRetryInitialDelay = FLUSH_RETRY_INITIAL_DELAY_SETTING.get(settings);
        this.flushInterval = FLUSH_INTERVAL_SETTING.get(settings);
        this.flushSizeThreshold = FLUSH_SIZE_SETTING.get(settings);
        this.uploadHedgeDelay = UPLOAD_HEDGE_DELAY_SETTING.get(settings);
        this.consistencyService = consistencyService;
        this.supportsMultipleProjects = supportsMultipleProjects;
        this.currentPrimaryTerm = currentPrimaryTerm;
        this.translogUploadAttemptsHistogram = meterRegistry.registerLongHistogram(
            TRANSLOG_UPLOAD_ATTEMPTS_HISTOGRAM,
            "number of attempts (including a potential hedge) it took to upload the translog to the object store",
            "count"
        );
        this.translogUploadTotalDurationHistogram = meterRegistry.registerLongHistogram(
            TRANSLOG_UPLOAD_TOTAL_DURATION_HISTOGRAM,
            "total time (includes time spent on failed attempts) until the translog is uploaded to the object store",
            "milliseconds",
            UploadDurationBuckets.BOUNDARIES_IN_MILLIS
        );
        this.translogUploadConsistencyCheckDurationHistogram = meterRegistry.registerLongHistogram(
            TRANSLOG_UPLOAD_CONSISTENCY_CHECK_DURATION_HISTOGRAM,
            "time taken to validate the cluster state is consistent with the root blob after a translog upload, including retries",
            "milliseconds",
            UploadDurationBuckets.BOUNDARIES_IN_MILLIS
        );
        this.translogUploadHedgesCounter = meterRegistry.registerLongCounter(
            TRANSLOG_UPLOAD_HEDGES_TOTAL,
            "number of translog-upload hedges that were started",
            "count"
        );
        this.translogUploadHedgesWonCounter = meterRegistry.registerLongCounter(
            TRANSLOG_UPLOAD_HEDGES_WON_TOTAL,
            "translog uploads completed by the hedge upload rather than the normal upload",
            "count"
        );
    }

    public void setBigArrays(BigArrays bigArrays) {
        this.bigArrays = bigArrays;
    }

    public long getMaxUploadedFile() {
        return nodeState.maxUploadedGeneration.get();
    }

    /**
     * The number of the next translog file this node will build. Every file built so far, including one whose upload has not finished,
     * has a lower number, and every operation added from now on goes into a file with this number or a higher one.
     * <p>
     * Unlike {@link #getMaxUploadedFile()}{@code  + 1}, this excludes files that are still uploading. Use it as the translog start file of
     * a shard that is new to this node and has no operations in the translog yet, such as one just restored from a snapshot, so that
     * files of an earlier shard with the same shard id are never replayed.
     */
    public long getNextFile() {
        // A file is built with the current generation, which is only incremented afterwards, both under this lock. Reading it while a
        // file is being built would return the number of a file that is about to hold operations of the earlier shard.
        synchronized (generateFlushLock) {
            return nodeState.currentGeneration.get();
        }
    }

    public void markShardCommitUploaded(ShardId shardId, long translogStartFile) {
        ShardSyncState shardSyncState = shardSyncStates.get(shardId);
        if (shardSyncState != null) {
            shardSyncState.markCommitUploaded(translogStartFile);
        }
    }

    public Set<BlobTranslogFile> getActiveTranslogFiles() {
        return Set.copyOf(nodeState.activeTranslogFiles);
    }

    public BigArrays bigArrays() {
        return bigArrays;
    }

    // visible for testing
    public long getTranslogBufferedDataSize() {
        NodeTranslogBuffer buffer = currentBuffer.get();
        return buffer == null ? 0L : buffer.getBufferSize();
    }

    @Override
    protected void doStart() {
        assert objectStoreService.lifecycleState() == Lifecycle.State.STARTED : "objectStoreService not started";
    }

    private class ScheduleFlush extends AbstractRunnable {

        private final NodeTranslogBuffer buffer;

        private ScheduleFlush(NodeTranslogBuffer buffer) {
            this.buffer = buffer;
        }

        @Override
        public void onFailure(Exception e) {
            logger.error("Unexpected exception when running schedule flush task", e);
            assert false;
        }

        @Override
        public void onRejection(Exception e) {
            if (e instanceof EsRejectedExecutionException esre && esre.isExecutorShutdown()) {
                logger.debug("translog flush task rejected due to shutdown");
            } else {
                onFailure(e);
            }
        }

        @Override
        protected void doRun() {
            if (buffer.markMinimumIntervalExhausted()) {
                executor.execute(new FlushTask(buffer));
            }
        }
    }

    private class FlushTask extends AbstractRunnable {

        private final NodeTranslogBuffer buffer;

        private FlushTask(NodeTranslogBuffer buffer) {
            this.buffer = buffer;
        }

        @Override
        public void onFailure(Exception e) {
            logger.error("Unexpected exception when running translog flush task", e);
            assert false;
        }

        @Override
        public void onRejection(Exception e) {
            if (e instanceof EsRejectedExecutionException esre && esre.isExecutorShutdown()) {
                logger.debug("translog flush task rejected due to shutdown");
            } else {
                onFailure(e);
            }
        }

        @Override
        protected void doRun() throws Exception {
            UploadTranslogTask uploadTask = null;
            synchronized (generateFlushLock) {
                if (currentBuffer.compareAndSet(buffer, null)) {
                    long generation = nodeState.currentGeneration.get();
                    CompoundTranslog translog = buffer.complete(generation, shardSyncStates.values());
                    if (translog != null) {
                        long beforeIncrement = nodeState.currentGeneration.getAndIncrement();
                        assert beforeIncrement == generation;
                        uploadTask = createUploadTask(translog);
                    }
                } else {
                    // The only thing that can steal the current buffer from this task is a close
                    assert isOpen.get() == false;
                }
            }
            if (uploadTask != null) {
                uploadTask.run();
            }
        }
    }

    @Override
    protected void doStop() {}

    @Override
    protected void doClose() {
        assert objectStoreService.lifecycleState() != Lifecycle.State.CLOSED : "objectStoreService should close after translogReplicator";
        isOpen.set(false);
        nodeState.close();
        shardSyncStates.values().forEach(ShardSyncState::close);
        Releasables.close(currentBuffer.getAndSet(null));
    }

    public void register(ShardId shardId, long primaryTerm, Consumer<LongsRef> persistedSeqNosConsumer) {
        logger.debug(() -> format("shard %s registered with translog replicator", shardId));
        var previous = shardSyncStates.put(
            shardId,
            new ShardSyncState(
                shardId,
                primaryTerm,
                () -> currentPrimaryTerm.applyAsLong(shardId),
                persistedSeqNosConsumer,
                threadPool.getThreadContext()
            )
        );
        assert previous == null;
    }

    public void unregister(ShardId shardId) {
        var unregistered = shardSyncStates.remove(shardId);
        if (unregistered == null) {
            // Shards register when their recovery starts, so a shard closed before that point was never registered
            // TODO: replace register/unregister with a closeable registration owned by each shard copy
            return;
        }
        logger.debug(() -> format("shard %s unregistered with translog replicator", shardId));
        unregistered.close();
    }

    public boolean isRegistered(ShardId shardId) {
        return shardSyncStates.containsKey(shardId);
    }

    public void add(final ShardId shardId, final Translog.Serialized operation, final long seqNo, final Translog.Location location) {
        addRecord(shardId, operation, new long[] { seqNo }, location);
    }

    /**
     * Adds a record carrying one or more operations ({@code seqNos} has one entry per operation).
     * Calls {@link NodeTranslogBuffer#writeToBuffer}.
     */
    public void addRecord(
        final ShardId shardId,
        final Translog.Serialized operation,
        final long[] seqNos,
        final Translog.Location location
    ) {
        try {
            ShardSyncState shardSyncState = getShardSyncStateSafe(shardId);
            while (true) {
                NodeTranslogBuffer nodeTranslogBuffer = getNodeTranslogBuffer();
                if (nodeTranslogBuffer.writeToBuffer(shardSyncState, operation, seqNos, location)) {
                    if (nodeTranslogBuffer.shouldFlushBufferDueToSize()) {
                        executor.execute(new FlushTask(nodeTranslogBuffer));
                    }
                    break;
                } else {
                    assert nodeTranslogBuffer != currentBuffer.get();
                }
            }
        } catch (IOException e) {
            // TODO: IOException is required by the interface of BytesReference#write. However, it should never throw. If it were to throw,
            // this exception would propogate to the TranslogWriter and I think fail the engine. However, we should discuss whether this is
            // enough protection.
            assert false;
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Returns an {@link OperationListener}, bound to the given shard, that forwards translog writes to this replicator. The
     * {@code shardId} is captured because a single {@link TranslogReplicator} is shared by every shard on the node and must be told
     * which shard each write belongs to.
     */
    public OperationListener listenerFor(ShardId shardId) {
        return (operation, seqNos, location) -> addRecord(shardId, operation, seqNos, location);
    }

    private NodeTranslogBuffer getNodeTranslogBuffer() {
        while (true) {
            NodeTranslogBuffer current = currentBuffer.get();
            if (current != null) {
                return current;
            } else if (isOpen.get() == false) {
                // Do not set a new translog buffer if we are closed.
                throw new AlreadyClosedException("Translog replicator has been closed");
            }
            NodeTranslogBuffer proposedBuffer = new NodeTranslogBuffer(bigArrays, flushSizeThreshold.getBytes());
            if (currentBuffer.compareAndSet(null, proposedBuffer)) {
                threadPool.schedule(new ScheduleFlush(proposedBuffer), flushInterval, EsExecutors.DIRECT_EXECUTOR_SERVICE);
                return proposedBuffer;
            }
        }
    }

    public boolean isSyncNeeded(final ShardId shardId) {
        ShardSyncState shardSyncState = getShardSyncStateSafe(shardId);
        return shardSyncState.syncNeeded();
    }

    public void sync(final ShardId shardId, Translog.Location location, ActionListener<Void> l) {
        ActionListener.run(l, listener -> {
            ShardSyncState shardSyncState = getShardSyncStateSafe(shardId);
            boolean completed = shardSyncState.ensureSynced(
                new Translog.Location(location.generation(), location.translogLocation() + location.size(), 0),
                listener
            );
            if (completed == false) {
                requestSyncFlush();
            }
        });
    }

    public void syncAll(final ShardId shardId, ActionListener<Void> l) {
        ActionListener.run(l, listener -> {
            ShardSyncState shardSyncState = getShardSyncStateSafe(shardId);
            boolean completed = shardSyncState.waitForAllSynced(listener);
            if (completed == false) {
                requestSyncFlush();
            }
        });
    }

    // visible for testing
    void requestSyncFlush() {
        NodeTranslogBuffer buffer = currentBuffer.get();
        if (buffer != null && buffer.markSyncRequested()) {
            executor.execute(new FlushTask(buffer));
        }
    }

    private ShardSyncState getShardSyncStateSafe(ShardId shardId) {
        ShardSyncState shardSyncState = shardSyncStates.get(shardId);
        if (shardSyncState == null) {
            throw ShardSyncState.alreadyClosedException(shardId);
        }
        return shardSyncState;
    }

    public class UploadTranslogTask extends RetryableAction<UploadTranslogTask> implements Comparable<UploadTranslogTask> {

        private final CompoundTranslog translog;
        private final BlobTranslogFileImpl translogFile;
        private final RefCounted uploadRefs;
        private final AtomicInteger uploadTryNumber = new AtomicInteger(0);
        private static final long UNSET = -1L;
        private long firstAttemptStartMillis = UNSET;
        private volatile boolean isUploaded = false;

        private enum UploadState {
            NOT_UPLOADED,
            UPLOADED_BY_NORMAL,
            UPLOADED_BY_HEDGE
        }

        private final AtomicReference<UploadState> uploadState = new AtomicReference<>(UploadState.NOT_UPLOADED);
        private volatile Scheduler.ScheduledCancellable hedgeTimer;

        private UploadTranslogTask(CompoundTranslog translog, ActionListener<UploadTranslogTask> listener) {
            super(
                org.apache.logging.log4j.LogManager.getLogger(TranslogReplicator.class),
                threadPool,
                flushRetryInitialDelay,
                TimeValue.timeValueSeconds(5),
                TimeValue.MAX_VALUE,
                listener,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            this.translog = translog;
            this.translogFile = new BlobTranslogFileImpl(translog.metadata());
            // Increment the ref of the translog file to prevent the following scenario: we end up with 2 uploads (one due to hedge),
            // one upload goes through, then we end up GCing the translog file, and afterwards the second upload also goes through.
            // In such a scenario we end up with a non-GCed translog file. Test in `testTranslogFileIsDeletedOnlyAfterBothUploadsComplete`.
            this.translogFile.incRef();
            this.uploadRefs = new AbstractRefCounted() {
                @Override
                protected void closeInternal() {
                    // also retain the bytes to ensure that a cancel call does not corrupt them before upload
                    Releasables.close(translog.bytes(), translogFile::decRef);
                }
            };
        }

        // used to keep track of the successful hedges and to guarantee we only complete the `listener` once in case of 2 parallel uploads
        private void uploaded(UploadState uploadedBy, ActionListener<UploadTranslogTask> listener) {
            assert uploadedBy != UploadState.NOT_UPLOADED;
            if (uploadState.compareAndSet(UploadState.NOT_UPLOADED, uploadedBy)) {
                listener.onResponse(this);
            }
        }

        // Checked before we are about to upload a translog file. If another parallel upload has already uploaded while waiting
        // queued behind other translog uploads, then we see that the translog is uploaded and do not upload the same translog again.
        private boolean alreadyUploaded() {
            return uploadState.get() != UploadState.NOT_UPLOADED;
        }

        // A translog-upload might be slow or might even hang, so once the first try of an `UploadTranslogTask` actually starts its blob
        // write (see `tryAction`), we schedule a hedge upload that will be fired after `UPLOAD_HEDGE_DELAY_SETTING` seconds.
        // - If the hedge upload completes first, then `isDone` is set in the `RetryableAction` of the `UploadTranslogTask`, so we will
        // stop retrying this `UploadTranslogTask`.
        // - If the normal (i.e., non-hedge) upload completes first (e.g., in less than `UPLOAD_HEDGE_DELAY_SETTING` seconds),
        // then `onFinished` is called, `hedgeTimer` is canceled and hence the hedge upload is never fired.
        private void hedge(ActionListener<UploadTranslogTask> listener) {
            if (alreadyUploaded() || uploadRefs.tryIncRef() == false) {
                return;
            }
            uploadTryNumber.incrementAndGet();
            objectStoreService.uploadTranslogFile(
                translog.metadata().name(),
                translog.bytes().data(),
                this::alreadyUploaded,
                // only count the hedge if we are actually about to start uploading
                translogUploadHedgesCounter::increment,
                ActionListener.releaseAfter(
                    ActionListener.wrap(
                        unused -> uploaded(UploadState.UPLOADED_BY_HEDGE, listener),
                        e -> logger.info(() -> format("failed hedged upload of translog file [%s]", translog.metadata().name()), e)
                    ),
                    uploadRefs::decRef
                )
            );
        }

        @Override
        public void tryAction(ActionListener<UploadTranslogTask> listener) {
            final boolean firstTry = uploadTryNumber.get() == 0;
            Runnable onBeforeUpload = () -> {};
            if (firstTry) {
                firstAttemptStartMillis = threadPool.relativeTimeInMillis();
            }

            if (firstTry && uploadHedgeDelay.getMillis() >= 0L) {
                // Only the first try starts a hedge upload, and this happens only when this first try is about to actually start the
                // translog upload (i.e., after any time the upload spent queued behind other translog uploads in the object store service).
                // By doing this we start the hedge only when the other upload is indeed slow and not just waiting in a queue, something
                // that would have exacerbated the situation.
                // Also note that `hedge` receives the listener from `tryAction`. If the `hedge` completes the upload first,
                // `RetryingListener.onResponse` sets `isDone` on the `RetryableAction`. An upcoming retry attempt (i.e., `tryAction`)
                // checks `isDone` is not set before executing, so the successful `hedge` stops all subsequent retries.
                onBeforeUpload = () -> hedgeTimer = threadPool.schedule(
                    () -> hedge(listener),
                    uploadHedgeDelay,
                    // ultimately the translog upload from the `hedge` (through `uploadTranslogFile`)
                    // dispatches the upload into the `stateless_translog` thread pool
                    EsExecutors.DIRECT_EXECUTOR_SERVICE
                );
            }
            if (uploadRefs.tryIncRef()) {
                uploadTryNumber.incrementAndGet();
                logger.trace(() -> format("attempt [%s] to upload translog file [%s]", uploadTryNumber, translog.metadata().name()));
                objectStoreService.uploadTranslogFile(
                    translog.metadata().name(),
                    translog.bytes().data(),
                    this::alreadyUploaded,
                    onBeforeUpload,
                    ActionListener.releaseAfter(ActionListener.wrap(unused -> {
                        logger.debug(() -> format("uploaded translog file [%s]", translog.metadata().name()));
                        uploaded(UploadState.UPLOADED_BY_NORMAL, listener);

                    }, e -> {
                        org.apache.logging.log4j.util.Supplier<Object> messageSupplier = () -> format(
                            "failed attempt [%s] to upload translog file [%s] to object store, will retry",
                            uploadTryNumber,
                            translog.metadata().name()
                        );
                        if (uploadTryNumber.get() == 5) {
                            logger.warn(messageSupplier, e);
                        } else {
                            logger.info(messageSupplier, e);
                        }
                        listener.onFailure(e);

                    }), uploadRefs::decRef)
                );
            } else {
                listener.onFailure(new ElasticsearchException("Cannot acquire upload lock."));
            }
        }

        private void markUploaded() {
            assert Thread.holdsLock(nodeState.ongoingUploads);
            assert isUploaded == false;
            isUploaded = true;
        }

        @Override
        public boolean shouldRetry(Exception e) {
            return isOpen.get();
        }

        @Override
        public void onFinished() {
            if (hedgeTimer != null) {
                hedgeTimer.cancel();
            }
            uploadRefs.decRef();
            super.onFinished();
        }

        // visible for testing
        protected boolean isUploaded() {
            return isUploaded;
        }

        @Override
        public int compareTo(UploadTranslogTask o) {
            return Long.compare(translog.metadata().generation(), o.translog.metadata().generation());
        }

        @Override
        public String toString() {
            return "UploadTranslogTask{" + "isUploaded=" + isUploaded + ", generation=" + translog.metadata().generation() + '}';
        }
    }

    // protected for testing
    protected UploadTranslogTask createUploadTask(CompoundTranslog translog) {
        UploadTranslogTask uploadTranslogTask = new UploadTranslogTask(translog, new ActionListener<>() {
            @Override
            public void onResponse(UploadTranslogTask task) {
                // just have an assert in case of a bug
                assert task.uploadTryNumber.get() >= 1 && task.firstAttemptStartMillis != UploadTranslogTask.UNSET;
                assert task.uploadState.get() != UploadTranslogTask.UploadState.NOT_UPLOADED;
                translogUploadAttemptsHistogram.record(task.uploadTryNumber.get());
                translogUploadTotalDurationHistogram.record(threadPool.relativeTimeInMillis() - task.firstAttemptStartMillis);
                if (task.uploadState.get() == UploadTranslogTask.UploadState.UPLOADED_BY_HEDGE) {
                    translogUploadHedgesWonCounter.increment();
                }
                nodeState.markUploadFinished(task);
            }

            @Override
            public void onFailure(Exception e) {
                // We only fully fail when the translog replicator is shutting down
                logger.info(
                    () -> "failed to upload translog file [" + translog.metadata().name() + "] due to translog replicator shutdown",
                    e
                );
                assert isOpen.get() == false;
            }
        });
        nodeState.markUploadStarting(uploadTranslogTask);
        return uploadTranslogTask;

    }

    public record CompoundTranslog(CompoundTranslogMetadata metadata, CompoundTranslogBytes bytes) {}

    public record CompoundTranslogMetadata(
        String name,
        long generation,
        Map<ShardId, Long> totalOps,
        Map<ShardId, ShardSyncState.SyncMarker> syncedLocations
    ) {}

    public record CompoundTranslogBytes(BytesReference data, Releasable onComplete) implements Releasable {

        @Override
        public void close() {
            onComplete.close();
        }
    }

    private class ValidateClusterStateForUploadTask extends RetryableAction<Void> implements Comparable<ValidateClusterStateForUploadTask> {

        private final long validateGeneration;
        private final ArrayList<BlobTranslogFileImpl> completedUploads;

        private ValidateClusterStateForUploadTask(
            long validateGeneration,
            ArrayList<BlobTranslogFileImpl> completedUploads,
            long startTimeMillis
        ) {
            super(
                org.apache.logging.log4j.LogManager.getLogger(TranslogReplicator.class),
                threadPool,
                flushRetryInitialDelay,
                TimeValue.timeValueSeconds(5),
                TimeValue.MAX_VALUE,
                new ActionListener<>() {
                    @Override
                    public void onResponse(Void unused) {
                        logger.debug(
                            () -> format(
                                "validated cluster state for translog file upload [validateGeneration=%s, files=%s]",
                                validateGeneration,
                                completedUploads.stream().map(BlobTranslogFile::blobName).toList()
                            )
                        );
                        translogUploadConsistencyCheckDurationHistogram.record(threadPool.relativeTimeInMillis() - startTimeMillis);
                        nodeState.markClusterStateValidateFinished(validateGeneration);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        // We only fully fail when the translog replicator is shutting down
                        logger.info(() -> "failed to validate cluster state due to translog replicator shutdown", e);
                    }
                },
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            this.validateGeneration = validateGeneration;
            this.completedUploads = completedUploads;
        }

        @Override
        public int compareTo(ValidateClusterStateForUploadTask o) {
            return Long.compare(validateGeneration, o.validateGeneration);
        }

        @Override
        public void tryAction(ActionListener<Void> listener) {
            logger.trace(
                () -> format(
                    "attempting to validate cluster state for translog file upload [validateGeneration=%s, files=%s]",
                    validateGeneration,
                    completedUploads.stream().map(BlobTranslogFile::blobName).toList()
                )
            );
            consistencyService.ensureClusterStateConsistentWithRootBlob(listener, TimeValue.MAX_VALUE);
        }

        @Override
        public boolean shouldRetry(Exception e) {
            return isOpen.get();
        }
    }

    private class ValidateClusterStateForDeleteTask extends RetryableAction<Void> {

        private final BlobTranslogFile fileToDelete;

        private ValidateClusterStateForDeleteTask(BlobTranslogFile fileToDelete) {
            super(
                org.apache.logging.log4j.LogManager.getLogger(TranslogReplicator.class),
                threadPool,
                flushRetryInitialDelay,
                TimeValue.timeValueSeconds(5),
                TimeValue.MAX_VALUE,
                new ActionListener<>() {
                    @Override
                    public void onResponse(Void unused) {
                        logger.debug(() -> format("validated cluster state for translog file delete [file=%s]", fileToDelete.blobName()));
                        nodeState.clusterStateValidateForDeleteFinished(fileToDelete);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        // We only fully fail when the translog replicator is shutting down
                        logger.info(() -> "failed to validate cluster state due to translog replicator shutdown", e);
                    }
                },
                threadPool.executor(ThreadPool.Names.GENERIC)
            );
            this.fileToDelete = fileToDelete;
        }

        @Override
        public void tryAction(ActionListener<Void> listener) {
            logger.trace(() -> format("attempting to validate cluster state for translog file delete [file=%s]", fileToDelete.blobName()));
            consistencyService.delayedEnsureClusterStateConsistentWithRootBlob(listener);
        }

        @Override
        public boolean shouldRetry(Exception e) {
            return isOpen.get();
        }
    }

    public abstract static class BlobTranslogFile extends AbstractRefCounted implements Comparable<BlobTranslogFile> {

        private final long generation;
        private final String blobName;
        private final Map<ShardId, Long> totalOps;
        private final Set<ShardId> includedShards;

        private volatile boolean safeForDelete = true;
        private ArrayList<ShardId> unsafeForDeleteShards = null;

        BlobTranslogFile(long generation, String blobName, Map<ShardId, Long> totalOps, Set<ShardId> includedShards) {
            this.generation = generation;
            this.blobName = blobName;
            this.totalOps = totalOps;
            this.includedShards = includedShards;
        }

        long generation() {
            return generation;
        }

        public String blobName() {
            return blobName;
        }

        public long getTotalOps(ShardId shardId) {
            return this.totalOps.getOrDefault(shardId, 0L);
        }

        @Override
        public int compareTo(BlobTranslogFile o) {
            return Long.compare(generation(), o.generation());
        }

        /**
         * Occasionally a shard will be closed with all of the translog files having been safely released. When this occurs, we must leave
         * the translog file on the object store in case it is required for a recovery. The method marks that the file cannot be deleted.
         * Dangling translog files will hang around on the object store until they are GC-ed after an indexing node is removed.
         */
        public void markUnsafeForDelete(ShardId shardId) {
            assert hasReferences();
            safeForDelete = false;
            synchronized (this) {
                if (unsafeForDeleteShards == null) {
                    unsafeForDeleteShards = new ArrayList<>();
                }
                unsafeForDeleteShards.add(shardId);
            }
        }

        private synchronized ArrayList<ShardId> unsafeForDeleteShards() {
            assert unsafeForDeleteShards != null;
            return unsafeForDeleteShards;
        }

        public boolean isSafeForDelete() {
            return safeForDelete;
        }

        @Override
        public String toString() {
            return "BlobTranslogFile{"
                + "generation="
                + generation
                + ", blobName='"
                + blobName
                + "', totalOps="
                + totalOps
                + ", includedShards="
                + includedShards
                + '}';
        }
    }

    private class BlobTranslogFileImpl extends BlobTranslogFile {

        private final Map<ShardId, ShardSyncState.SyncMarker> syncedLocations;

        private BlobTranslogFileImpl(CompoundTranslogMetadata metadata) {
            super(metadata.generation(), metadata.name(), metadata.totalOps(), metadata.syncedLocations().keySet());
            this.syncedLocations = metadata.syncedLocations();
        }

        @Override
        protected void closeInternal() {
            nodeState.clusterStateValidateForFileDelete(this);
        }
    }

    private class NodeSyncState {

        private final AtomicLong maxUploadedGeneration = new AtomicLong(-1);

        private final AtomicLong currentGeneration = new AtomicLong(0);
        private final PriorityQueue<UploadTranslogTask> ongoingUploads = new PriorityQueue<>();
        private boolean closed = false;

        private final AtomicLong validateClusterStateGeneration = new AtomicLong(0);
        private final PriorityQueue<ValidateClusterStateForUploadTask> ongoingValidateClusterState = new PriorityQueue<>();

        private final Set<BlobTranslogFile> activeTranslogFiles = ConcurrentCollections.newConcurrentSet();

        private void markUploadStarting(final UploadTranslogTask uploadTranslogTask) {
            synchronized (ongoingUploads) {
                if (closed) {
                    uploadTranslogTask.cancel(new ElasticsearchException("Node shutting down"));
                    return;
                }

                ongoingUploads.add(uploadTranslogTask);
                BlobTranslogFileImpl translogFile = uploadTranslogTask.translogFile;
                CompoundTranslogMetadata metadata = uploadTranslogTask.translog.metadata();
                for (Map.Entry<ShardId, ShardSyncState.SyncMarker> entry : metadata.syncedLocations().entrySet()) {
                    assert translogFile.getTotalOps(entry.getKey()) > 0;
                    ShardSyncState shardSyncState = shardSyncStates.get(entry.getKey());
                    // If the shard sync state has been deregistered we can just ignore
                    if (shardSyncState != null) {
                        translogFile.incRef();
                        shardSyncState.markSyncStarting(entry.getValue().primaryTerm(), translogFile);
                    }
                }
            }
        }

        private void markUploadFinished(UploadTranslogTask uploadTask) {
            long uploadedNodeTranslogGeneration = uploadTask.translog.metadata().generation();
            maxUploadedGeneration.getAndAccumulate(uploadedNodeTranslogGeneration, Math::max);
            // We lock on ongoingSyncs to ensure that we transition all synced translog files to the validate step.
            synchronized (ongoingUploads) {
                assert ongoingUploads.isEmpty() == false;
                uploadTask.markUploaded();
                if (ongoingUploads.peek() == uploadTask) {
                    ArrayList<BlobTranslogFileImpl> completedSyncs = new ArrayList<>(2);
                    Iterator<UploadTranslogTask> iterator = ongoingUploads.iterator();
                    while (iterator.hasNext()) {
                        UploadTranslogTask entry = iterator.next();
                        if (entry.isUploaded) {
                            completedSyncs.add(entry.translogFile);
                            iterator.remove();
                        } else {
                            break;
                        }
                    }

                    // Submit the cluster state validate under lock so that the validate generations increase in order.
                    triggerClusterStateValidate(completedSyncs);
                } else {
                    assert checkUploadTranslogTask(uploadedNodeTranslogGeneration)
                        : "Unable to find upload translog task with generation: "
                            + uploadedNodeTranslogGeneration
                            + " in ongoing upload generations: "
                            + ongoingUploads;
                }
            }
        }

        private boolean checkUploadTranslogTask(long nodeTranslogGeneration) {
            return ongoingUploads.stream()
                .filter(t -> t.translog.metadata().generation == nodeTranslogGeneration)
                .findAny()
                .map(t -> t.isUploaded)
                .orElse(false);
        }

        private void triggerClusterStateValidate(ArrayList<BlobTranslogFileImpl> completedSyncs) {
            final ValidateClusterStateForUploadTask validateClusterStateTask;
            synchronized (ongoingValidateClusterState) {
                validateClusterStateTask = new ValidateClusterStateForUploadTask(
                    validateClusterStateGeneration.getAndIncrement(),
                    completedSyncs,
                    threadPool.relativeTimeInMillis()
                );
                ongoingValidateClusterState.add(validateClusterStateTask);
            }

            validateClusterStateTask.run();
        }

        private boolean projectUnderDeletion(ShardId shardId, Metadata metadata, ProjectStateRegistry projectStateRegistry) {
            var optionalProjectMetadata = metadata.lookupProject(shardId.getIndex());
            if (optionalProjectMetadata.isEmpty()) {
                // TODO: is it possible for this check to see no metadata?
                final var message = Strings.format(
                    "project not found for shard [%s] during translog file upload validation, treating as marked for deletion",
                    shardId
                );
                assert false : message;
                logger.warn(message);
                return true;
            }
            return projectStateRegistry.isProjectMarkedForDeletion(optionalProjectMetadata.get().id());
        }

        private void markClusterStateValidateFinished(long validateGeneration) {
            HashSet<ShardSyncState> modifiedShardSyncedLocations = new HashSet<>();
            HashSet<ShardSyncState> shardsUnderProjectDeletion = new HashSet<>();
            HashSet<ShardSyncState> shardsWithNewPrimaryTerm = new HashSet<>();
            final var clusterState = consistencyService.state();
            final var clusterStateMetadata = clusterState.metadata();
            final var projectStateRegistry = ProjectStateRegistry.get(clusterState);
            synchronized (ongoingValidateClusterState) {
                Iterator<ValidateClusterStateForUploadTask> iterator = ongoingValidateClusterState.iterator();
                while (iterator.hasNext()) {
                    ValidateClusterStateForUploadTask task = iterator.next();
                    // Complete any validate listeners with a generation less or equal to the completed generation
                    if (validateGeneration >= task.validateGeneration) {
                        task.completedUploads.forEach(upload -> {
                            try {
                                activeTranslogFiles.add(upload);
                                for (Map.Entry<ShardId, ShardSyncState.SyncMarker> entry : upload.syncedLocations.entrySet()) {
                                    ShardSyncState shardSyncState = shardSyncStates.get(entry.getKey());
                                    if (shardSyncState == null) {
                                        logger.debug(
                                            () -> format(
                                                "skipped shard %s sync notification after translog file [%s] upload because "
                                                    + "shard unregistered",
                                                entry.getKey(),
                                                upload.blobName()
                                            )
                                        );
                                        continue;
                                    }
                                    if (supportsMultipleProjects
                                        && projectUnderDeletion(entry.getKey(), clusterStateMetadata, projectStateRegistry)) {
                                        shardsUnderProjectDeletion.add(shardSyncState);
                                        logger.debug(
                                            () -> format(
                                                "skipped shard %s sync notification after translog file [%s] upload because "
                                                    + "project is marked for deletion",
                                                entry.getKey(),
                                                upload.blobName()
                                            )
                                        );
                                    } else {
                                        ShardSyncState.SyncMarker syncMarker = entry.getValue();
                                        boolean syncFinishedAccepted = shardSyncState.markSyncFinished(syncMarker);
                                        if (syncFinishedAccepted) {
                                            modifiedShardSyncedLocations.add(shardSyncState);
                                        } else if (shardSyncState.isPrimaryTermStale()) {
                                            assert assertTermStaleOrDeleted(syncMarker.primaryTerm(), shardSyncState.currentPrimaryTerm());
                                            shardsWithNewPrimaryTerm.add(shardSyncState);
                                            logger.debug(
                                                () -> format(
                                                    "skipped shard %s sync notification after translog file [%s] upload "
                                                        + "because primary term advanced [syncPrimaryTerm=%s, currentPrimaryTerm=%s]",
                                                    entry.getKey(),
                                                    upload.blobName(),
                                                    syncMarker.primaryTerm(),
                                                    shardSyncState.currentPrimaryTerm()
                                                )
                                            );
                                        } else {
                                            logger.debug(
                                                () -> format(
                                                    "skipped shard %s sync notification after translog file [%s] upload "
                                                        + "because the marker belongs to an earlier registration "
                                                        + "[syncPrimaryTerm=%s, currentPrimaryTerm=%s]",
                                                    entry.getKey(),
                                                    upload.blobName(),
                                                    syncMarker.primaryTerm(),
                                                    shardSyncState.currentPrimaryTerm()
                                                )
                                            );
                                        }
                                    }
                                }
                            } finally {
                                upload.decRef();
                            }
                        });
                        iterator.remove();
                    } else {
                        break;
                    }
                }
            }
            for (ShardSyncState modifiedShardSyncedLocation : modifiedShardSyncedLocations) {
                modifiedShardSyncedLocation.notifyListeners();
            }
            for (ShardSyncState shardSyncState : shardsUnderProjectDeletion) {
                // TODO: consider defining a dedicated ProjectNotFoundException instead of reusing ResourceNotFoundException
                shardSyncState.failPendingListeners(
                    new ResourceNotFoundException(
                        "The project containing shard [" + shardSyncState.getShardId() + "] is marked for deletion"
                    )
                );
            }
            for (ShardSyncState shardSyncState : shardsWithNewPrimaryTerm) {
                shardSyncState.failPendingListeners(ShardSyncState.stalePrimaryTermException(shardSyncState.getShardId()));
            }
        }

        private static boolean assertTermStaleOrDeleted(long markerTerm, long currentTerm) {
            assert markerTerm < currentTerm || currentTerm == Long.MIN_VALUE;
            return true;
        }

        private void clusterStateValidateForFileDelete(BlobTranslogFile fileToDelete) {
            boolean removed = activeTranslogFiles.remove(fileToDelete);
            // If the file is not safe for delete just ignore. We clean it up in memory by removing it from activeTranslogFiles, but it is
            // left on the object store for potential recovery usage.
            if (fileToDelete.isSafeForDelete()) {
                final ValidateClusterStateForDeleteTask validateClusterStateTask = new ValidateClusterStateForDeleteTask(fileToDelete);
                validateClusterStateTask.run();
            } else {
                logger.warn(
                    "translog file {} left dangling on object store because shards {} marked it unsafe for deletion",
                    fileToDelete.blobName(),
                    fileToDelete.unsafeForDeleteShards()
                );
            }
            assert removed;
        }

        private void clusterStateValidateForDeleteFinished(BlobTranslogFile fileToDelete) {
            ClusterState state = consistencyService.state();
            if (allShardsAtLeastYellow(fileToDelete, state)) {
                deleteFile(fileToDelete);
            } else {
                ClusterStateObserver observer = new ClusterStateObserver(
                    state.version(),
                    consistencyService.clusterService().getClusterApplierService(),
                    null,
                    logger,
                    threadPool.getThreadContext()
                );

                observer.waitForNextChange(new ClusterStateObserver.Listener() {
                    @Override
                    public void onNewClusterState(ClusterState state) {
                        assert allShardsAtLeastYellow(fileToDelete, state);
                        deleteFile(fileToDelete);
                    }

                    @Override
                    public void onClusterServiceClose() {
                        logger.info("wait for yellow shards to delete translog blob file cancelled due to shutdown");
                    }

                    @Override
                    public void onTimeout(TimeValue timeout) {
                        assert false : "No timeout.";
                    }
                }, newState -> allShardsAtLeastYellow(fileToDelete, newState));
            }
        }

        private void deleteFile(BlobTranslogFile fileToDelete) {
            for (ShardId shardId : fileToDelete.includedShards) {
                ShardSyncState shardSyncState = shardSyncStates.get(shardId);
                if (shardSyncState != null) {
                    shardSyncState.markTranslogDeleted(fileToDelete.generation());
                }
            }
            logger.debug(() -> format("scheduling translog file [%s] for async delete", fileToDelete.blobName()));
            objectStoreService.asyncDeleteTranslogFile(fileToDelete.blobName);
        }

        private static boolean allShardsAtLeastYellow(BlobTranslogFile fileToDelete, ClusterState state) {
            if (state.blocks().hasGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK)) {
                return false;
            }
            for (ShardId shardId : fileToDelete.includedShards) {
                if (isShardRed(state, shardId)) {
                    return false;
                }
            }
            return true;
        }

        private static boolean isShardRed(ClusterState state, ShardId shardId) {
            final Index index = shardId.getIndex();
            final ProjectMetadata projectMetadata = state.metadata().lookupProject(index).orElse(null);
            if (projectMetadata == null) {
                logger.debug("index not found while checking if shard {} is red", shardId);
                return false;
            }

            var indexRoutingTable = state.routingTable(projectMetadata.id()).index(index);
            if (indexRoutingTable == null) {
                // This should not be possible since https://github.com/elastic/elasticsearch/issues/33888
                logger.warn("found no index routing for {} but found it in metadata", shardId);
                assert false;
                // better safe than sorry in this case.
                return true;
            }
            var shardRoutingTable = indexRoutingTable.shard(shardId.id());
            assert shardRoutingTable != null;
            return new ClusterShardHealth(shardId.getId(), shardRoutingTable).getStatus() == ClusterHealthStatus.RED;
        }

        public void close() {
            synchronized (ongoingUploads) {
                closed = true;
                // Don't remove. Just cancel since this only happens on shutdown.
                ongoingUploads.forEach(r -> r.cancel(new ElasticsearchException("Node shutting down")));
            }
        }
    }
}
