/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine;

import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.IndexCommit;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.search.ReferenceManager;
import org.apache.lucene.store.Directory;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.admin.indices.forcemerge.ForceMergeRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.engine.CommitStats;
import org.elasticsearch.index.engine.ElasticsearchIndexDeletionPolicy;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.engine.EngineCreationFailureException;
import org.elasticsearch.index.engine.EngineException;
import org.elasticsearch.index.engine.SafeCommitInfo;
import org.elasticsearch.index.engine.Segment;
import org.elasticsearch.index.engine.SegmentsStats;
import org.elasticsearch.index.mapper.DocumentParser;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.seqno.SeqNoStats;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.DenseVectorStats;
import org.elasticsearch.index.shard.DocsStats;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardFieldStats;
import org.elasticsearch.index.shard.ShardLongFieldRange;
import org.elasticsearch.index.shard.SparseVectorStats;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.index.translog.TranslogStats;
import org.elasticsearch.search.suggest.completion.CompletionStats;
import org.elasticsearch.transport.Transports;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.stateless.commits.HollowIndexEngineDeletionPolicy;
import org.elasticsearch.xpack.stateless.commits.HollowShardsService;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.Lock;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * An {@link org.elasticsearch.index.engine.Engine} implementation for hollow index shards, i.e. shards that can't process ingestion
 * until they are unhollowed and the engine is swapped with an {@link org.elasticsearch.xpack.stateless.engine.IndexEngine}.
 *
 * The main objective of the hollow index engine is to decrease the memory footprint of inactive (ingestion-less) indexing shards.
 */
public class HollowIndexEngine extends Engine {

    private final StatelessCommitService statelessCommitService;
    private final HollowShardsService hollowShardsService;
    private final ShardFieldStats shardFieldStats;
    private final DocsStats docsStats;
    private final List<ReferenceManager.RefreshListener> externalRefreshListeners;
    private final List<ReferenceManager.RefreshListener> internalRefreshListeners;
    private final HollowCommitMetadata commit;
    private final Object segmentInfosLock = new Object();
    @Nullable
    private volatile SegmentInfos segmentInfos;
    private final IndexCommit indexCommit;
    private final SafeCommitInfo safeCommitInfo;
    private final SeqNoStats seqNoStats;

    /**
     * Only used for managing acquired/released index commits
     */
    private final ElasticsearchIndexDeletionPolicy indexDeletionPolicy;

    @SuppressWarnings("this-escape")
    public HollowIndexEngine(
        EngineConfig config,
        StatelessCommitService statelessCommitService,
        HollowShardsService hollowShardsService,
        HollowCommitMetadata commit,
        @Nullable SegmentInfos segmentInfos
    ) {
        super(config);
        assert segmentInfos == null || segmentInfos.getGeneration() == commit.generation() : segmentInfos + " vs " + commit;

        this.statelessCommitService = statelessCommitService;
        this.hollowShardsService = hollowShardsService;
        this.externalRefreshListeners = wrapForAssertions(config.getExternalRefreshListener(), config);
        this.internalRefreshListeners = wrapForAssertions(config.getInternalRefreshListener(), config);

        try {
            store.incRef();
            Directory directory = store.directory();
            boolean success = false;
            try {
                assert Transports.assertNotTransportThread("opening directory reader of a read-only hollow engine");
                this.commit = commit;
                this.segmentInfos = segmentInfos;
                final var seqNoInfo = SequenceNumbers.loadSeqNoInfoFromLuceneCommit(commit.userData().entrySet());
                this.seqNoStats = new SeqNoStats(
                    seqNoInfo.maxSeqNo(),
                    seqNoInfo.localCheckpoint(),
                    config.getGlobalCheckpointSupplier().getAsLong()
                );
                this.safeCommitInfo = new SafeCommitInfo(seqNoStats.getLocalCheckpoint(), commit.maxDoc());
                this.docsStats = buildDocsStats(commit);
                this.shardFieldStats = buildShardFieldStats(commit);
                try {
                    var policy = config.getIndexDeletionPolicyWrapper().apply(null);
                    if (policy instanceof HollowIndexEngineDeletionPolicy hollowIndexEngineDeletionPolicy) {
                        hollowIndexEngineDeletionPolicy.onInit(new HollowIndexCommit(commit, directory), safeCommitInfo);
                        // Acquires the latest commit for the life of the HollowIndexEngine, it will be released in #closeNoLock
                        this.indexCommit = hollowIndexEngineDeletionPolicy.acquireIndexCommit(true);
                        this.indexDeletionPolicy = hollowIndexEngineDeletionPolicy;
                    } else {
                        throw new IllegalStateException(
                            "Expected ["
                                + HollowIndexEngineDeletionPolicy.class.getName()
                                + "] but got ["
                                + policy.getClass().getName()
                                + ']'
                        );
                    }
                } catch (Exception e) {
                    throw new EngineCreationFailureException(
                        config.getShardId(),
                        "Failed to initialize index deletion policy for hollow index engine",
                        e
                    );
                }
                success = true;
            } finally {
                if (success == false) {
                    IOUtils.close(store::decRef);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e); // this is stupid
        }
    }

    /**
     * This is used by internal functions of the Engine that are not supported by the hollow engine, e.g., getReferenceManager, to
     * return an exception that qualifies for the
     * {@link org.elasticsearch.action.support.TransportActions#isShardNotAvailableException(java.lang.Throwable)} function.
     * <p>
     * Some operations that may unhollow (e.g., force merge, pre-update) via
     * {@link HollowShardsService#beforeMutableOperation(IndexShard, boolean, java.util.concurrent.Executor, ActionListener)}
     * ultimately can still race with hollowing as they do not prevent a shard from being relocated. So they may end up calling
     * these unsupported functions on a hollow engine,
     * similarly to how they may end up calling the functions on a closed/relocated shard. They handle such eventualities by handling
     * qualifying exceptions specially, e.g., by ignoring them (in the case of force merge) or retrying (in the case of pre-update).
     */
    protected void throwShardNotAvailableException(String message) {
        throw new NoShardAvailableActionException(shardId, message);
    }

    public StatelessCommitService getStatelessCommitService() {
        return statelessCommitService;
    }

    protected static ShardFieldStats buildShardFieldStats(HollowCommitMetadata commit) throws IOException {
        assert commit.userData().containsKey(IndexEngine.SHARD_FIELD_STATS)
            : "missing shard field stats in user data of commit gen " + commit.generation();
        final var shardFieldStatsString = commit.userData().get(IndexEngine.SHARD_FIELD_STATS);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, shardFieldStatsString)) {
            return ShardFieldStats.PARSER.parse(parser, null);
        }
    }

    @Override
    public ShardFieldStats shardFieldStats() {
        return shardFieldStats;
    }

    @Override
    public FieldInfos shardFieldInfos() {
        // Field caps API is serviced by the search tier. So it is fine to return empty field infos for hollow indexing shards.
        return FieldInfos.EMPTY;
    }

    public HollowCommitMetadata getHollowCommitMetadata() {
        return commit;
    }

    /**
     * Returns the segment infos of the hollow commit, reading them from the store if the engine was opened without them.
     */
    @Override
    public SegmentInfos getLastCommittedSegmentInfos() {
        var infos = segmentInfos;
        if (infos == null) {
            synchronized (segmentInfosLock) {
                infos = segmentInfos;
                if (infos == null) {
                    assert Transports.assertNotTransportThread("reading segment infos of a hollow engine");
                    logger.debug("reading segment infos of hollow commit generation [{}] from the store", commit.generation());
                    try {
                        infos = Lucene.readSegmentInfos(indexCommit);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                    assert HollowCommitMetadata.of(infos).equals(commit)
                        : "segment infos read from the store " + HollowCommitMetadata.of(infos) + " do not match " + commit;
                    segmentInfos = infos;
                }
            }
        }
        return infos;
    }

    /**
     * Returns the segment infos of the hollow commit if they have already been read, without reading them from the store.
     */
    @Nullable
    public SegmentInfos getLastCommittedSegmentInfosIfLoaded() {
        return segmentInfos;
    }

    @Override
    public CommitStats commitStats() {
        return commit.commitStats();
    }

    @Override
    public String getHistoryUUID() {
        return commit.userData().get(Engine.HISTORY_UUID_KEY);
    }

    @Override
    public long getWritingBytes() {
        return 0;
    }

    @Override
    public CompletionStats completionStats(String... fieldNamePatterns) {
        return new CompletionStats();
    }

    protected static DocsStats buildDocsStats(HollowCommitMetadata commit) throws IOException {
        assert commit.userData().containsKey(IndexEngine.DOC_STATS)
            : "missing docs stats in user data of commit gen " + commit.generation();
        final var shardFieldStatsString = commit.userData().get(IndexEngine.DOC_STATS);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, shardFieldStatsString)) {
            return DocsStats.PARSER.parse(parser, null);
        }
    }

    @Override
    public DocsStats docStats() {
        return docsStats;
    }

    @Override
    public SegmentsStats segmentsStats(boolean includeSegmentFileSizes, boolean includeUnloadedSegments) {
        return new SegmentsStats();
    }

    @Override
    public long getIndexBufferRAMBytesUsed() {
        return 0;
    }

    @Override
    public List<Segment> segments() {
        return segments(true, false);
    }

    @Override
    public List<Segment> segments(boolean includeVectorFormatsInfo, boolean includeAutoCalibration) {
        throw new UnsupportedOperationException("hollow shard does not support reading segments");
    }

    @Override
    public DenseVectorStats denseVectorStats(MappingLookup mappingLookup) {
        return new DenseVectorStats();
    }

    @Override
    public SparseVectorStats sparseVectorStats(MappingLookup mappingLookup) {
        return new SparseVectorStats();
    }

    @Override
    public long getIndexThrottleTimeInMillis() {
        return 0;
    }

    @Override
    public boolean isThrottled() {
        return false;
    }

    @Override
    public void trimOperationsFromTranslog(long belowTerm, long aboveSeqNo) throws EngineException {}

    @Override
    public IndexResult index(Index index) {
        assert false : "index should not be called on a hollow engine";
        throw new UnsupportedOperationException("indexing is not supported on a hollow engine");
    }

    @Override
    public DeleteResult delete(Delete delete) {
        assert false : "delete should not be called on a hollow engine";
        throw new UnsupportedOperationException("deletes are not supported on a hollow engine");
    }

    @Override
    public NoOpResult noOp(NoOp noOp) {
        assert false : "noOp should not be called on a hollow engine";
        throw new UnsupportedOperationException("no-ops are not supported on a hollow engine");
    }

    @Override
    public GetResult get(
        Get get,
        MappingLookup mappingLookup,
        DocumentParser documentParser,
        SplitShardCountSummary splitShardCountSummary,
        Function<Searcher, Searcher> searcherWrapper
    ) {
        throwShardNotAvailableException("gets are not supported on a hollow engine");
        return null;
    }

    @Override
    public GetResult getForUpdate(
        Get get,
        MappingLookup mappingLookup,
        DocumentParser documentParser,
        Function<Searcher, Searcher> searcherWrapper
    ) {
        throwShardNotAvailableException("updates are not supported on a hollow engine");
        return null;
    }

    @Override
    public void prepareForEngineReset() {
        hollowShardsService.ensureHollowShard(shardId, true, "hollow index engine requires the shard to be hollow");
        logger.debug(() -> "preparing to reset hollow index engine for shard " + shardId);
    }

    @Override
    public Lock postRecoveryRefreshLock() {
        return engineConfig.getEngineResetLock().writeLock();
    }

    @Override
    public RefreshResult refresh(String source) {
        // Acquire the engine reset write lock to avoid shard engine resets to run concurrently while calling the refresh listeners.
        // We could use the engine reset read lock instead, but since we need refresh listeners to be called by a single thread at a time
        // using the write lock avoids maintaining a second exclusive lock just for this.
        //
        // In some cases, the engine reset write lock is already held when this refresh method is called:
        // - when the HollowIndexEngine is created upon a reset during the relocation action
        // - when the post_recovery refresh is executed during shard recovery
        //
        // In other cases, during normal run of the shard, sometimes the will be a no-op and the refresh listeners won't be called if the
        // engine reset read lock is held by something else (e.g., concurrent getEngine usages). We think it is OK.
        final var engineWriteLock = engineConfig.getEngineResetLock().writeLock();
        if (engineWriteLock.tryLock()) {
            try {
                // The reader is opened at hollowing time once and is never refreshed internally.
                // We should still call the refresh listeners as some downstream logic depends on refresh listeners being invoked
                // to populate internal data structures.
                try {
                    executeListeners(externalRefreshListeners, ReferenceManager.RefreshListener::beforeRefresh);
                    executeListeners(internalRefreshListeners, ReferenceManager.RefreshListener::beforeRefresh);
                } finally {
                    executeListeners(externalRefreshListeners, listener -> listener.afterRefresh(false));
                    executeListeners(internalRefreshListeners, listener -> listener.afterRefresh(false));
                }
            } finally {
                engineWriteLock.unlock();
            }
        }
        return new RefreshResult(false, config().getPrimaryTermSupplier().getAsLong(), commit.generation());
    }

    @Override
    public void maybeRefresh(String source, ActionListener<RefreshResult> listener) throws EngineException {
        ActionListener.completeWith(listener, () -> refresh(source));
    }

    @Override
    public void writeIndexingBuffer() throws IOException {}

    @Override
    public boolean shouldPeriodicallyFlush() {
        return false;
    }

    @Override
    protected void flushHoldingLock(boolean force, boolean waitIfOngoing, FlushResultListener listener) throws EngineException {
        // This returns a flush result which is not skipped due to collision. Mostly to appease flushOnIdle so it does not retry
        // endlessly unnecessarily. Itself does not actually flush anything but does ensure flush of the current generation
        // (the hollow commit) is completed before invoking the listener.
        final long generation = commit.generation();
        statelessCommitService.addListenerForUploadedGeneration(shardId, generation, listener.map(v -> new FlushResult(false, generation)));
    }

    @Override
    public void trimUnreferencedTranslogFiles() throws EngineException {}

    @Override
    public boolean shouldRollTranslogGeneration() {
        return false;
    }

    @Override
    public void rollTranslogGeneration() throws EngineException {}

    @Override
    public void forceMerge(boolean flush, int maxNumSegments, boolean onlyExpungeDeletes, String forceMergeUUID) throws EngineException,
        IOException {
        if (maxNumSegments == ForceMergeRequest.Defaults.MAX_NUM_SEGMENTS) {
            // noop
        } else if (maxNumSegments < commit.segmentCount()) {
            throwShardNotAvailableException(
                "force merge is not supported on a hollow engine, "
                    + "target max number of segments["
                    + maxNumSegments
                    + "], "
                    + "current number of segments["
                    + commit.segmentCount()
                    + "]."
            );
        } else {
            logger.debug(
                "current number of segments[{}] is not greater than target max number of segments[{}].",
                commit.segmentCount(),
                maxNumSegments
            );
        }
    }

    private IndexCommitRef acquireIndexCommitRef(final boolean acquiringSafeCommit) {
        store.incRef();
        boolean success = false;
        try {
            final var indexCommit = indexDeletionPolicy.acquireIndexCommit(acquiringSafeCommit);
            final var commitRef = new IndexCommitRef(
                indexCommit,
                () -> IOUtils.close(() -> indexDeletionPolicy.releaseIndexCommit(indexCommit), store::decRef)
            );
            success = true;
            return commitRef;
        } finally {
            if (success == false) {
                store.decRef();
            }
        }
    }

    @Override
    public IndexCommitRef acquireLastIndexCommit(boolean flushFirst) throws EngineException {
        if (flushFirst) {
            final PlainActionFuture<FlushResult> future = new PlainActionFuture<>();
            /// Ensure the hollow commit has completed its flush so that it can be read from the object store by snapshot.
            /// Values for the `force` and `waitIfOngoing` arguments make no difference as they are just placeholders to
            /// satisfy the method signature. See also [#flushHoldingLock]
            flush(false, true, future);
            future.actionGet();
        }
        return acquireIndexCommitRef(false);
    }

    @Override
    public IndexCommitRef acquireSafeIndexCommit() throws EngineException {
        return acquireIndexCommitRef(true);
    }

    @Override
    public SafeCommitInfo getSafeCommitInfo() {
        return safeCommitInfo;
    }

    @Override
    protected void closeNoLock(String reason, CountDownLatch closedLatch) {
        if (isClosed.compareAndSet(false, true)) {
            try {
                IOUtils.close(() -> indexDeletionPolicy.releaseIndexCommit(indexCommit), store::decRef);
            } catch (Exception ex) {
                logger.warn("failed to close hollow engine", ex);
            } finally {
                closedLatch.countDown();
            }
        }
    }

    // package-protected for testing
    void awaitClose() {
        super.awaitPendingClose();
    }

    @Override
    public void activateThrottling() {
        // Hollow engine doesn't support ingestion and has no local files
        // so there should be no reason to ever throttle it.
        // However, `ShardsDiskUsageMonitor` may decide to add the shard to the list of shards to flush and throttle
        // during relocation before it is hollowed.
        // The engine is then reset in `TransportStatelessPrimaryRelocationAction` making it hollow
        // and `ShardsDiskUsageMonitor` later calls `activateThrottling` on now-hollow engine.
        // Because of that we can't assert this method is never called.
    }

    @Override
    public void deactivateThrottling() {}

    @Override
    public void suspendThrottling() {}

    @Override
    public void resumeThrottling() {}

    @Override
    public int restoreLocalHistoryFromTranslog(TranslogRecoveryRunner translogRecoveryRunner) throws IOException {
        return 0;
    }

    @Override
    public int fillSeqNoGaps(long primaryTerm) throws IOException {
        return 0;
    }

    @Override
    public void recoverFromTranslog(TranslogRecoveryRunner translogRecoveryRunner, long recoverUpToSeqNo, ActionListener<Void> listener) {
        listener.onResponse(null);
    }

    @Override
    public void skipTranslogRecovery() {}

    @Override
    public void maybePruneDeletes() {}

    @Override
    public void updateMaxUnsafeAutoIdTimestamp(long newTimestamp) {}

    @Override
    public long getMaxSeqNoOfUpdatesOrDeletes() {
        return seqNoStats.getMaxSeqNo();
    }

    @Override
    public void advanceMaxSeqNoOfUpdatesOrDeletes(long maxSeqNoOfUpdatesOnPrimary) {
        assert maxSeqNoOfUpdatesOnPrimary <= getMaxSeqNoOfUpdatesOrDeletes()
            : maxSeqNoOfUpdatesOnPrimary + ">" + getMaxSeqNoOfUpdatesOrDeletes();
    }

    @Override
    public ShardLongFieldRange getRawFieldRange(String field) throws IOException {
        // Unknown because more docs may be added in the future, e.g., by unhollowing the shard and ingesting data.
        return ShardLongFieldRange.UNKNOWN;
    }

    @Override
    public GetResult getFromTranslog(
        Get get,
        MappingLookup mappingLookup,
        DocumentParser documentParser,
        Function<Searcher, Searcher> searcherWrapper
    ) {
        return null;
    }

    @Override
    protected ReferenceManager<ElasticsearchDirectoryReader> getReferenceManager(SearcherScope scope) {
        throwShardNotAvailableException("getting reference manager / searcher is not supported on a hollow engine");
        return null;
    }

    @Override
    public boolean isTranslogSyncNeeded() {
        return false;
    }

    @Override
    public void asyncEnsureTranslogSynced(Translog.Location location, Consumer<Exception> listener) {
        listener.accept(null);
    }

    @Override
    public void asyncEnsureGlobalCheckpointSynced(long globalCheckpoint, Consumer<Exception> listener) {
        listener.accept(null);
    }

    @Override
    public void syncTranslog() throws IOException {}

    @Override
    public Closeable acquireHistoryRetentionLock() {
        return () -> {};
    }

    @Override
    public int countChanges(String source, long fromSeqNo, long toSeqNo) throws IOException {
        return 0;
    }

    @Override
    public Translog.Snapshot newChangesSnapshot(
        String source,
        long fromSeqNo,
        long toSeqNo,
        boolean requiredFullRange,
        boolean singleConsumer,
        boolean accessStats,
        long maxChunkSize,
        long maxPreloadedSourceBytes
    ) throws IOException {
        return Translog.Snapshot.EMPTY;
    }

    @Override
    public boolean hasCompleteOperationHistory(String reason, long startingSeqNo) {
        return startingSeqNo > seqNoStats.getMaxSeqNo();
    }

    @Override
    public long getMinRetainedSeqNo() {
        throw new UnsupportedOperationException();
    }

    @Override
    public TranslogStats getTranslogStats() {
        return new TranslogStats();
    }

    @Override
    public Translog.Location getTranslogLastWriteLocation() {
        return new Translog.Location(0, 0, 0);
    }

    @Override
    public long getMaxSeqNo() {
        return seqNoStats.getMaxSeqNo();
    }

    @Override
    public long getProcessedLocalCheckpoint() {
        return seqNoStats.getLocalCheckpoint();
    }

    @Override
    public long getPersistedLocalCheckpoint() {
        return seqNoStats.getLocalCheckpoint();
    }

    @Override
    public SeqNoStats getSeqNoStats(long globalCheckpoint) {
        // Hollow shards do not ingest, and flush before being hollow, so we expect the GCP to be the same as the one stored.
        assert globalCheckpoint == -1L // special case from LocalShardSnapshot#maxSeqNo()
            || seqNoStats.getGlobalCheckpoint() == globalCheckpoint
            : "expected global checkpoint [" + seqNoStats.getGlobalCheckpoint() + "] but got [" + globalCheckpoint + "]";
        return seqNoStats;
    }

    @Override
    public long getLastSyncedGlobalCheckpoint() {
        return seqNoStats.getGlobalCheckpoint();
    }

    @Override
    public long getLastUnsafeSegmentGenerationForGets() {
        return commit.generation();
    }

    @Override
    public boolean refreshNeeded() {
        return false;
    }

    private static <T> void executeListeners(List<T> listeners, CheckedConsumer<T, IOException> consumer) {
        if (listeners != null) {
            for (T listener : listeners) {
                try {
                    consumer.accept(listener);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
    }

    private static final class HollowIndexCommit extends IndexCommit {

        private final HollowCommitMetadata commit;
        private final Directory directory;

        private HollowIndexCommit(HollowCommitMetadata commit, Directory directory) {
            this.commit = commit;
            this.directory = directory;
        }

        @Override
        public String getSegmentsFileName() {
            return commit.segmentsFileName();
        }

        @Override
        public Collection<String> getFileNames() {
            return commit.files();
        }

        @Override
        public Directory getDirectory() {
            return directory;
        }

        @Override
        public void delete() {
            throw new UnsupportedOperationException("This IndexCommit does not support deletions");
        }

        @Override
        public boolean isDeleted() {
            return false;
        }

        @Override
        public int getSegmentCount() {
            return commit.segmentCount();
        }

        @Override
        public long getGeneration() {
            return commit.generation();
        }

        @Override
        public Map<String, String> getUserData() {
            return commit.userData();
        }

        @Override
        public String toString() {
            return "HollowIndexCommit{segments=" + getSegmentsFileName() + '}';
        }
    }
}
