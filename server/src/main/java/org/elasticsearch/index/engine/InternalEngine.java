/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.logging.log4j.Logger;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.IndexCommit;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.LiveIndexWriterConfig;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeScheduler;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.OneMergeWrappingMergePolicy;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SoftDeletesRetentionMergePolicy;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ReferenceManager;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.LockObtainFailedException;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.InfoStream;
import org.apache.lucene.util.LongsRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterApplierService;
import org.elasticsearch.common.ReferenceDocs;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.lucene.LoggerInfoStream;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.lucene.uid.Versions;
import org.elasticsearch.common.lucene.uid.VersionsAndSeqNoResolver;
import org.elasticsearch.common.lucene.uid.VersionsAndSeqNoResolver.DocIdAndSeqNo;
import org.elasticsearch.common.lucene.uid.VersionsAndSeqNoResolver.DocIdAndVersion;
import org.elasticsearch.common.metrics.CounterMetric;
import org.elasticsearch.common.metrics.MeanMetric;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.AsyncIOProcessor;
import org.elasticsearch.common.util.concurrent.KeyedLock;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.env.Environment;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.index.cache.query.TrivialQueryCachingPolicy;
import org.elasticsearch.index.codec.TrackingPostingsInMemoryBytesCodec;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.DocumentParser;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.IdLoader;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.SliceIdFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.merge.MergeStats;
import org.elasticsearch.index.merge.OnGoingMerge;
import org.elasticsearch.index.seqno.LocalCheckpointTracker;
import org.elasticsearch.index.seqno.SeqNoStats;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardLongFieldRange;
import org.elasticsearch.index.shard.ShardSplittingQuery;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.index.translog.TranslogConfig;
import org.elasticsearch.index.translog.TranslogCorruptedException;
import org.elasticsearch.index.translog.TranslogDeletionPolicy;
import org.elasticsearch.index.translog.TranslogStats;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.suggest.completion.CompletionStats;
import org.elasticsearch.sourcebatch.MappedColumns;
import org.elasticsearch.sourcebatch.Slicer;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;

public class InternalEngine extends Engine {

    /**
     * When we last pruned expired tombstones from versionMap.deletes:
     */
    private volatile long lastDeleteVersionPruneTimeMSec;

    private final Translog translog;
    private final ElasticsearchMergeScheduler mergeScheduler;

    private final IndexWriter indexWriter;

    private final ExternalReaderManager externalReaderManager;
    private final ElasticsearchReaderManager internalReaderManager;

    private final ReentrantLock flushLock = new ReentrantLock();
    private final ReentrantLock optimizeLock = new ReentrantLock();

    // A uid (in the form of BytesRef) to the version map
    // we use the hashed variant since we iterate over it and check removal and additions on existing keys
    private final LiveVersionMap versionMap;
    private final LiveVersionMapArchive liveVersionMapArchive;
    // Records the last known generation during which LiveVersionMap was in unsafe mode. This indicates that only after this
    // generation it is safe to rely on the LiveVersionMap for a real-time get.
    // TODO: move the following two to the stateless plugin
    private final AtomicLong lastUnsafeSegmentGenerationForGets;
    // Records the segment generation for the currently ongoing commit if any, or the last finished commit otherwise.
    private final AtomicLong preCommitSegmentGeneration;

    private volatile SegmentInfos lastCommittedSegmentInfos;

    private final IndexThrottle throttle;

    private final LocalCheckpointTracker localCheckpointTracker;

    private final ElasticsearchIndexDeletionPolicy indexDeletionPolicy;

    // How many callers are currently requesting index throttling. Currently there are only two situations where we do this: when merges
    // are falling behind and when writing indexing buffer to disk is too slow. When this is 0, there is no throttling, else we throttle
    // incoming indexing ops to a single thread:
    private final AtomicInteger throttleRequestCount = new AtomicInteger();
    private final AtomicBoolean pendingTranslogRecovery = new AtomicBoolean(false);
    private final AtomicLong maxUnsafeAutoIdTimestamp = new AtomicLong(-1);
    private final AtomicLong maxSeenAutoIdTimestamp = new AtomicLong(-1);
    // max_seq_no_of_updates_or_deletes tracks the max seq_no of update or delete operations that have been processed in this engine.
    // An index request is considered as an update if it overwrites existing documents with the same docId in the Lucene index.
    // The value of this marker never goes backwards, and is tracked/updated differently on primary and replica.
    private final AtomicLong maxSeqNoOfUpdatesOrDeletes;
    private final CounterMetric numVersionLookups = new CounterMetric();
    private final CounterMetric numIndexVersionsLookups = new CounterMetric();
    // Lucene operations since this engine was opened - not include operations from existing segments.
    private final CounterMetric numDocDeletes = new CounterMetric();
    private final CounterMetric numDocAppends = new CounterMetric();
    private final CounterMetric numDocUpdates = new CounterMetric();
    private final MeanMetric totalFlushTimeExcludingWaitingOnLock = new MeanMetric();

    private final NumericDocValuesField softDeletesField = Lucene.newSoftDeletesField();
    private final SoftDeletesPolicy softDeletesPolicy;
    private final LastRefreshedCheckpointListener lastRefreshedCheckpointListener;
    private final FlushListeners flushListener;
    private final AsyncIOProcessor<Tuple<Long, Translog.Location>> translogSyncProcessor;

    private final CompletionStatsCache completionStatsCache;

    private final AtomicBoolean trackTranslogLocation = new AtomicBoolean(false);
    private final KeyedLock<Long> noOpKeyedLock = new KeyedLock<>();
    private final AtomicBoolean shouldPeriodicallyFlushAfterBigMerge = new AtomicBoolean(false);

    /**
     * If multiple writes passed {@link InternalEngine#tryAcquireInFlightDocs(Operation, int)} but they haven't adjusted
     * {@link IndexWriter#getPendingNumDocs()} yet, then IndexWriter can fail with too many documents. In this case, we have to fail
     * the engine because we already generated sequence numbers for write operations; otherwise we will have gaps in sequence numbers.
     * To avoid this, we keep track the number of documents that are being added to IndexWriter, and account it in
     * {@link InternalEngine#tryAcquireInFlightDocs(Operation, int)}. Although we can double count some inFlight documents in IW and Engine,
     * this shouldn't be an issue because it happens for a short window and we adjust the inFlightDocCount once an indexing is completed.
     */
    private final AtomicLong inFlightDocCount = new AtomicLong();

    private final int maxDocs;

    @Nullable
    private final String historyUUID;

    /**
     * UUID value that is updated on force merge and on other Lucene-only content changes
     * that do not advance max seqno (e.g. reshard cleanup via {@link #onShardContentChanged()}).
     * Included in snapshot shard-state identity via {@link Engine#FORCE_MERGE_UUID_KEY}.
     */
    @Nullable
    private volatile String forceMergeUUID;

    private final LongSupplier relativeTimeInNanosSupplier;

    private volatile long lastFlushTimestamp;

    private final ByteSizeValue totalDiskSpace;

    private final boolean useTsdbSyntheticId;

    protected static final String REAL_TIME_GET_REFRESH_SOURCE = "realtime_get";
    protected static final String REAL_TIME_GET_FOR_UPDATE_REFRESH_SOURCE = "realtime_get_for_update";
    protected static final String UNSAFE_VERSION_MAP_REFRESH_SOURCE = "unsafe_version_map";

    public static final String TOO_MANY_DOCS_MESSAGE_PREFIX = "Number of documents in the shard cannot exceed [";
    // The message Lucene's IndexWriter uses for a term over IndexWriter.MAX_TERM_LENGTH
    private static final String IMMENSE_TERM_MESSAGE_PREFIX = "Document contains at least one immense term in field=";

    @SuppressWarnings("this-escape")
    public InternalEngine(EngineConfig engineConfig) {
        this(engineConfig, IndexWriter.MAX_DOCS, LocalCheckpointTracker::new);
    }

    @SuppressWarnings("this-escape")
    InternalEngine(EngineConfig engineConfig, int maxDocs, BiFunction<Long, Long, LocalCheckpointTracker> localCheckpointTrackerSupplier) {
        super(engineConfig);
        this.maxDocs = maxDocs;
        if (engineConfig.getIndexSettings().useTimeSeriesSyntheticId()) {
            logger.info("using TSDB with synthetic id");
            useTsdbSyntheticId = true;
        } else {
            useTsdbSyntheticId = false;
        }
        this.relativeTimeInNanosSupplier = config().getRelativeTimeInNanosSupplier();
        this.lastFlushTimestamp = relativeTimeInNanosSupplier.getAsLong(); // default to creation timestamp
        this.liveVersionMapArchive = createLiveVersionMapArchive();
        this.versionMap = new LiveVersionMap(liveVersionMapArchive);
        final TranslogDeletionPolicy translogDeletionPolicy = new TranslogDeletionPolicy();
        store.incRef();
        IndexWriter writer = null;
        Translog translog = null;
        ExternalReaderManager externalReaderManager = null;
        ElasticsearchReaderManager internalReaderManager = null;
        MergeScheduler scheduler = null;
        boolean success = false;
        try {
            this.lastDeleteVersionPruneTimeMSec = engineConfig.getThreadPool().relativeTimeInMillis();
            mergeScheduler = createMergeScheduler(
                engineConfig.getShardId(),
                engineConfig.getIndexSettings(),
                engineConfig.getThreadPoolMergeExecutorService(),
                engineConfig.getMergeMetrics()
            );
            scheduler = mergeScheduler.getMergeScheduler();
            throttle = new IndexThrottle(pauseIndexingOnThrottle);
            try {
                store.trimUnsafeCommits(config().getTranslogConfig().getTranslogPath());
                translog = openTranslog(
                    engineConfig,
                    translogDeletionPolicy,
                    engineConfig.getGlobalCheckpointSupplier(),
                    translogPersistedSeqNosConsumer()
                );
                assert translog.getGeneration() != null;
                this.translog = translog;
                this.totalDiskSpace = ByteSizeValue.of(Environment.getFileStore(translog.location()).getTotalSpace(), ByteSizeUnit.BYTES);
                this.lastCommittedSegmentInfos = store.readLastCommittedSegmentsInfo();
                this.softDeletesPolicy = newSoftDeletesPolicy();
                this.indexDeletionPolicy = newIndexDeletionPolicy(engineConfig, logger, translog, softDeletesPolicy);
                this.localCheckpointTracker = createLocalCheckpointTracker(localCheckpointTrackerSupplier);
                writer = createWriter();
                bootstrapAppendOnlyInfoFromWriter(writer);
                final Map<String, String> commitData = commitDataAsMap(writer);
                historyUUID = loadHistoryUUID(commitData);
                forceMergeUUID = commitData.get(FORCE_MERGE_UUID_KEY);
                indexWriter = writer;
            } catch (IOException | TranslogCorruptedException e) {
                throw new EngineCreationFailureException(shardId, "failed to create engine", e);
            } catch (AssertionError e) {
                // IndexWriter throws AssertionError on init, if asserts are enabled, if any files don't exist, but tests that
                // randomly throw FNFE/NSFE can also hit this:
                if (ExceptionsHelper.stackTrace(e).contains("org.apache.lucene.index.IndexWriter.filesExist")) {
                    throw new EngineCreationFailureException(shardId, "failed to create engine", e);
                } else {
                    throw e;
                }
            }
            externalReaderManager = createReaderManager(new RefreshWarmerListener(logger, isClosed, engineConfig));
            internalReaderManager = externalReaderManager.internalReaderManager;
            this.internalReaderManager = wrapForAssertions(internalReaderManager, engineConfig);
            this.externalReaderManager = wrapForAssertions(externalReaderManager, engineConfig);
            internalReaderManager.addListener(versionMap);
            this.lastUnsafeSegmentGenerationForGets = new AtomicLong(lastCommittedSegmentInfos.getGeneration());
            this.preCommitSegmentGeneration = new AtomicLong(lastCommittedSegmentInfos.getGeneration());
            assert pendingTranslogRecovery.get() == false : "translog recovery can't be pending before we set it";
            // don't allow commits until we are done with recovering
            pendingTranslogRecovery.set(true);
            for (ReferenceManager.RefreshListener listener : engineConfig.getExternalRefreshListener()) {
                this.externalReaderManager.addListener(listener);
            }
            for (ReferenceManager.RefreshListener listener : engineConfig.getInternalRefreshListener()) {
                this.internalReaderManager.addListener(listener);
            }
            this.lastRefreshedCheckpointListener = new LastRefreshedCheckpointListener(localCheckpointTracker.getProcessedCheckpoint());
            this.internalReaderManager.addListener(lastRefreshedCheckpointListener);
            maxSeqNoOfUpdatesOrDeletes = new AtomicLong(SequenceNumbers.max(localCheckpointTracker.getMaxSeqNo(), translog.getMaxSeqNo()));
            if (localCheckpointTracker.getPersistedCheckpoint() < localCheckpointTracker.getMaxSeqNo()) {
                IdLoader idLoader = IdLoader.create(engineConfig.getIndexSettings(), engineConfig.getMapperService().mappingLookup());
                try (Searcher searcher = acquireSearcher("restore_version_map_and_checkpoint_tracker", SearcherScope.INTERNAL)) {
                    restoreVersionMapAndCheckpointTracker(
                        Lucene.wrapAllDocsLive(searcher.getDirectoryReader()),
                        engineConfig.getIndexSettings().getIndexVersionCreated(),
                        idLoader
                    );
                } catch (IOException e) {
                    throw new EngineCreationFailureException(
                        config().getShardId(),
                        "failed to restore version map and local checkpoint tracker",
                        e
                    );
                }
            }
            completionStatsCache = new CompletionStatsCache(() -> acquireSearcher("completion_stats"));
            this.externalReaderManager.addListener(completionStatsCache);
            this.flushListener = new FlushListeners(logger, engineConfig.getThreadPool().getThreadContext());
            this.translogSyncProcessor = createTranslogSyncProcessor(logger, engineConfig.getThreadPool().getThreadContext());
            success = true;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(writer, translog, internalReaderManager, externalReaderManager, scheduler);
                if (isClosed.get() == false) {
                    // failure we need to dec the store reference
                    store.decRef();
                }
            }
        }
        logger.trace("created new InternalEngine");
    }

    private LocalCheckpointTracker createLocalCheckpointTracker(
        BiFunction<Long, Long, LocalCheckpointTracker> localCheckpointTrackerSupplier
    ) throws IOException {
        final long maxSeqNo;
        final long localCheckpoint;
        final SequenceNumbers.CommitInfo seqNoStats = SequenceNumbers.loadSeqNoInfoFromLuceneCommit(
            lastCommittedSegmentInfos.userData.entrySet()
        );
        maxSeqNo = seqNoStats.maxSeqNo();
        localCheckpoint = seqNoStats.localCheckpoint();
        logger.trace("recovered maximum sequence number [{}] and local checkpoint [{}]", maxSeqNo, localCheckpoint);
        return localCheckpointTrackerSupplier.apply(maxSeqNo, localCheckpoint);
    }

    protected Consumer<LongsRef> translogPersistedSeqNosConsumer() {
        return seqNos -> {
            final LocalCheckpointTracker tracker = getLocalCheckpointTracker();
            assert tracker != null || getTranslog().isOpen() == false;
            if (tracker != null) {
                tracker.markSeqNosAsPersisted(seqNos);
            }
        };
    }

    private SoftDeletesPolicy newSoftDeletesPolicy() throws IOException {
        final Map<String, String> commitUserData = lastCommittedSegmentInfos.userData;
        final long lastMinRetainedSeqNo;
        if (commitUserData.containsKey(Engine.MIN_RETAINED_SEQNO)) {
            lastMinRetainedSeqNo = Long.parseLong(commitUserData.get(Engine.MIN_RETAINED_SEQNO));
        } else {
            lastMinRetainedSeqNo = Long.parseLong(commitUserData.get(SequenceNumbers.MAX_SEQ_NO)) + 1;
        }
        return new SoftDeletesPolicy(
            translog::getLastSyncedGlobalCheckpoint,
            lastMinRetainedSeqNo,
            engineConfig.getIndexSettings().getSoftDeleteRetentionOperations(),
            engineConfig.retentionLeasesSupplier(),
            shouldRetainForPeerRecovery()
        );
    }

    /**
     * Whether the soft deletes policy should retain operations for peer recovery. When {@code true} (the default), the policy considers
     * the local checkpoint of the safe commit, retention leases, and retention operations to determine the min retained sequence number.
     * Subclasses that don't support peer recovery (e.g. serverless) can override this to return {@code false} so that the min retained
     * sequence number advances based solely on the global checkpoint, allowing the most aggressive reclamation of soft-deleted documents.
     */
    protected boolean shouldRetainForPeerRecovery() {
        return true;
    }

    protected ElasticsearchIndexDeletionPolicy newIndexDeletionPolicy(
        EngineConfig engineConfig,
        Logger logger,
        Translog translog,
        SoftDeletesPolicy softDeletesPolicy
    ) {
        var wrapper = engineConfig.getIndexDeletionPolicyWrapper();
        assert wrapper != null : "no index deletion policy wrapper for " + engineConfig.getShardId();
        return wrapper.apply(
            new CombinedDeletionPolicy(
                logger,
                translog.getDeletionPolicy(),
                softDeletesPolicy,
                translog::getLastSyncedGlobalCheckpoint,
                newCommitsListener()
            )
        );
    }

    @Nullable
    private CombinedDeletionPolicy.CommitsListener newCommitsListener() {
        IndexCommitListener listener = engineConfig.getIndexCommitListener();
        if (listener != null) {
            final IndexCommitListener wrappedListener = Assertions.ENABLED ? assertingCommitsOrderListener(listener) : listener;
            return new CombinedDeletionPolicy.CommitsListener() {
                @Override
                public void onNewAcquiredCommit(final IndexCommit commit, final Set<String> additionalFiles) {
                    final IndexCommitRef indexCommitRef = acquireIndexCommitRef(() -> commit);
                    var primaryTerm = config().getPrimaryTermSupplier().getAsLong();
                    assert indexCommitRef.getIndexCommit() == commit;
                    wrappedListener.onNewCommit(shardId, store, primaryTerm, indexCommitRef, additionalFiles);
                }

                @Override
                public void onDeletedCommit(IndexCommit commit) {
                    wrappedListener.onIndexCommitDelete(shardId, commit);
                }
            };
        }
        return null;
    }

    private IndexCommitListener assertingCommitsOrderListener(final IndexCommitListener listener) {
        final AtomicLong generation = new AtomicLong(0L);
        return new IndexCommitListener() {
            @Override
            public void onNewCommit(
                ShardId shardId,
                Store store,
                long primaryTerm,
                IndexCommitRef indexCommitRef,
                Set<String> additionalFiles
            ) {
                final long nextGen = indexCommitRef.getIndexCommit().getGeneration();
                final long prevGen = generation.getAndSet(nextGen);
                assert prevGen < nextGen
                    : "Expect new commit generation "
                        + nextGen
                        + " to be greater than previous commit generation "
                        + prevGen
                        + " for shard "
                        + shardId;
                listener.onNewCommit(shardId, store, primaryTerm, indexCommitRef, additionalFiles);
            }

            @Override
            public void onIndexCommitDelete(ShardId shardId, IndexCommit deletedCommit) {
                listener.onIndexCommitDelete(shardId, deletedCommit);
            }
        };
    }

    @Override
    public CompletionStats completionStats(String... fieldNamePatterns) {
        return completionStatsCache.get(fieldNamePatterns);
    }

    /**
     * This reference manager delegates all it's refresh calls to another (internal) ReaderManager
     * The main purpose for this is that if we have external refreshes happening we don't issue extra
     * refreshes to clear version map memory etc. this can cause excessive segment creation if heavy indexing
     * is happening and the refresh interval is low (i.e. 1 sec)
     * <p>
     * This also prevents segment starvation where an internal reader holds on to old segments literally forever
     * since no indexing is happening and refreshes are only happening to the external reader manager, while with
     * this specialized implementation an external refresh will immediately be reflected on the internal reader
     * and old segments can be released in the same way previous version did this (as a side effect of _refresh)
     */
    @SuppressForbidden(reason = "reference counting is required here")
    private static final class ExternalReaderManager extends ReferenceManager<ElasticsearchDirectoryReader> {
        private final BiConsumer<ElasticsearchDirectoryReader, ElasticsearchDirectoryReader> refreshListener;
        private final ElasticsearchReaderManager internalReaderManager;
        private boolean isWarmedUp; // guarded by refreshLock

        ExternalReaderManager(
            ElasticsearchReaderManager internalReaderManager,
            BiConsumer<ElasticsearchDirectoryReader, ElasticsearchDirectoryReader> refreshListener
        ) throws IOException {
            this.refreshListener = refreshListener;
            this.internalReaderManager = internalReaderManager;
            this.current = internalReaderManager.acquire(); // steal the reference without warming up
        }

        @Override
        protected ElasticsearchDirectoryReader refreshIfNeeded(ElasticsearchDirectoryReader referenceToRefresh) throws IOException {
            // we simply run a blocking refresh on the internal reference manager and then steal its reader
            // it's a save operation since we acquire the reader which incs it's reference but then down the road
            // steal it by calling incRef on the "stolen" reader
            internalReaderManager.maybeRefreshBlocking();
            final ElasticsearchDirectoryReader newReader = internalReaderManager.acquire();
            if (isWarmedUp == false || newReader != referenceToRefresh) {
                boolean success = false;
                try {
                    refreshListener.accept(newReader, isWarmedUp ? referenceToRefresh : null);
                    isWarmedUp = true;
                    success = true;
                } finally {
                    if (success == false) {
                        internalReaderManager.release(newReader);
                    }
                }
            }
            // nothing has changed - both ref managers share the same instance so we can use reference equality
            if (referenceToRefresh == newReader) {
                internalReaderManager.release(newReader);
                return null;
            } else {
                return newReader; // steal the reference
            }
        }

        @Override
        protected boolean tryIncRef(ElasticsearchDirectoryReader reference) {
            return reference.tryIncRef();
        }

        @Override
        protected int getRefCount(ElasticsearchDirectoryReader reference) {
            return reference.getRefCount();
        }

        @Override
        protected void decRef(ElasticsearchDirectoryReader reference) throws IOException {
            reference.decRef();
        }
    }

    @Override
    final boolean assertSearcherIsWarmedUp(String source, SearcherScope scope) {
        if (scope == SearcherScope.EXTERNAL) {
            switch (source) {
                // we can access segment_stats while a shard is still in the recovering state.
                case "segments":
                case SEGMENTS_STATS_SOURCE:
                    // FieldInfos can be accessed before the external reader is fully warmed up.
                case FIELD_HAS_VALUE_SOURCE:
                    break;
                default:
                    assert externalReaderManager.isWarmedUp : "searcher was not warmed up yet for source[" + source + "]";
            }
        }
        return true;
    }

    @Override
    public int restoreLocalHistoryFromTranslog(TranslogRecoveryRunner translogRecoveryRunner) throws IOException {
        try (var ignored = acquireEnsureOpenRef()) {
            final long localCheckpoint = localCheckpointTracker.getProcessedCheckpoint();
            try (Translog.Snapshot snapshot = getTranslog().newSnapshot(localCheckpoint + 1, Long.MAX_VALUE)) {
                return translogRecoveryRunner.run(this, snapshot);
            }
        }
    }

    @Override
    public int fillSeqNoGaps(long primaryTerm) throws IOException {
        try (var ignored = acquireEnsureOpenRef()) {
            final long localCheckpoint = localCheckpointTracker.getProcessedCheckpoint();
            final long maxSeqNo = localCheckpointTracker.getMaxSeqNo();
            int numNoOpsAdded = 0;
            for (long seqNo = localCheckpoint + 1; seqNo <= maxSeqNo; seqNo = localCheckpointTracker.getProcessedCheckpoint()
                + 1 /* leap-frog the local checkpoint */) {
                innerNoOp(new NoOp(seqNo, primaryTerm, Operation.Origin.PRIMARY, System.nanoTime(), "filling gaps"));
                numNoOpsAdded++;
                assert seqNo <= localCheckpointTracker.getProcessedCheckpoint()
                    : "local checkpoint did not advance; was ["
                        + seqNo
                        + "], now ["
                        + localCheckpointTracker.getProcessedCheckpoint()
                        + "]";

            }
            syncTranslog(); // to persist noops associated with the advancement of the local checkpoint
            assert localCheckpointTracker.getPersistedCheckpoint() == maxSeqNo
                : "persisted local checkpoint did not advance to max seq no; is ["
                    + localCheckpointTracker.getPersistedCheckpoint()
                    + "], max seq no ["
                    + maxSeqNo
                    + "]";
            return numNoOpsAdded;
        }
    }

    private void bootstrapAppendOnlyInfoFromWriter(IndexWriter writer) {
        for (Map.Entry<String, String> entry : writer.getLiveCommitData()) {
            if (MAX_UNSAFE_AUTO_ID_TIMESTAMP_COMMIT_ID.equals(entry.getKey())) {
                assert maxUnsafeAutoIdTimestamp.get() == -1
                    : "max unsafe timestamp was assigned already [" + maxUnsafeAutoIdTimestamp.get() + "]";
                updateAutoIdTimestamp(Long.parseLong(entry.getValue()), true);
            }
        }
    }

    @Override
    public void recoverFromTranslog(TranslogRecoveryRunner translogRecoveryRunner, long recoverUpToSeqNo, ActionListener<Void> listener) {
        ActionListener.runWithResource(listener, this::acquireEnsureOpenRef, (l, ignoredRef) -> {
            if (pendingTranslogRecovery.get() == false) {
                throw new IllegalStateException("Engine has already been recovered");
            }
            recoverFromTranslogInternal(translogRecoveryRunner, recoverUpToSeqNo, l.delegateResponse((ll, e) -> {
                try {
                    pendingTranslogRecovery.set(true); // just play safe and never allow commits on this see #ensureCanFlush
                    failEngine("failed to recover from translog", e);
                } catch (Exception inner) {
                    e.addSuppressed(inner);
                }
                ll.onFailure(e);
            }));
        });
    }

    @Override
    public void skipTranslogRecovery() {
        assert pendingTranslogRecovery.get() : "translogRecovery is not pending but should be";
        pendingTranslogRecovery.set(false); // we are good - now we can commit
    }

    protected boolean pendingTranslogRecovery() {
        return pendingTranslogRecovery.get();
    }

    private void recoverFromTranslogInternal(
        TranslogRecoveryRunner translogRecoveryRunner,
        long recoverUpToSeqNo,
        ActionListener<Void> listener
    ) {
        ActionListener.run(listener, l -> {
            final int opsRecovered;
            final long localCheckpoint = getProcessedLocalCheckpoint();
            if (localCheckpoint < recoverUpToSeqNo) {
                try (Translog.Snapshot snapshot = newTranslogSnapshot(localCheckpoint + 1, recoverUpToSeqNo)) {
                    opsRecovered = translogRecoveryRunner.run(this, snapshot);
                } catch (Exception e) {
                    throw new EngineException(shardId, "failed to recover from translog", e);
                }
            } else {
                opsRecovered = 0;
            }
            // flush if we recovered something or if we have references to older translogs
            // note: if opsRecovered == 0 and we have older translogs it means they are corrupted or 0 length.
            assert pendingTranslogRecovery.get() : "translogRecovery is not pending but should be";
            pendingTranslogRecovery.set(false); // we are good - now we can commit
            logger.trace(
                () -> format(
                    "flushing post recovery from translog: ops recovered [%s], current translog generation [%s]",
                    opsRecovered,
                    translog.currentFileGeneration()
                )
            );

            // flush might do something async and complete the listener on a different thread, from which we must fork back to a generic
            // thread to continue with recovery, but if it doesn't do anything async then there's no need to fork, hence why we use a
            // SubscribableListener here
            final var flushListener = new SubscribableListener<FlushResult>();
            flush(false, true, flushListener);
            flushListener.addListener(l.delegateFailureAndWrap((ll, r) -> {
                translog.trimUnreferencedReaders();
                ll.onResponse(null);
            }), engineConfig.getThreadPool().generic(), null);
        });
    }

    protected Translog.Snapshot newTranslogSnapshot(long fromSeqNo, long toSeqNo) throws IOException {
        return translog.newSnapshot(fromSeqNo, toSeqNo);
    }

    private Translog openTranslog(
        EngineConfig engineConfig,
        TranslogDeletionPolicy translogDeletionPolicy,
        LongSupplier globalCheckpointSupplier,
        Consumer<LongsRef> persistedSequenceNumbersConsumer
    ) throws IOException {

        final TranslogConfig translogConfig = engineConfig.getTranslogConfig();
        final Map<String, String> userData = store.readLastCommittedSegmentsInfo().getUserData();
        final String translogUUID = Objects.requireNonNull(userData.get(Translog.TRANSLOG_UUID_KEY));
        // We expect that this shard already exists, so it must already have an existing translog else something is badly wrong!
        return new Translog(
            translogConfig,
            translogUUID,
            translogDeletionPolicy,
            globalCheckpointSupplier,
            engineConfig.getPrimaryTermSupplier(),
            persistedSequenceNumbersConsumer,
            TranslogOperationAsserter.withEngineConfig(engineConfig)
        );
    }

    // Package private for testing purposes only
    Translog getTranslog() {
        ensureOpen();
        return translog;
    }

    // Package private for testing purposes only
    boolean hasAcquiredIndexCommitsForTesting() {
        return indexDeletionPolicy.hasAcquiredIndexCommitsForTesting();
    }

    @Override
    public boolean isTranslogSyncNeeded() {
        return getTranslog().syncNeeded();
    }

    private AsyncIOProcessor<Tuple<Long, Translog.Location>> createTranslogSyncProcessor(Logger logger, ThreadContext threadContext) {
        return new AsyncIOProcessor<>(logger, 1024, threadContext) {
            @Override
            protected void write(List<Tuple<Tuple<Long, Translog.Location>, Consumer<Exception>>> candidates) throws IOException {
                try {
                    Translog.Location location = Translog.Location.EMPTY;
                    long processGlobalCheckpoint = UNASSIGNED_SEQ_NO;
                    for (Tuple<Tuple<Long, Translog.Location>, Consumer<Exception>> syncMarkers : candidates) {
                        Tuple<Long, Translog.Location> marker = syncMarkers.v1();
                        long globalCheckpointToSync = marker.v1();
                        if (globalCheckpointToSync != UNASSIGNED_SEQ_NO) {
                            processGlobalCheckpoint = SequenceNumbers.max(processGlobalCheckpoint, globalCheckpointToSync);
                        }
                        location = location.compareTo(marker.v2()) >= 0 ? location : marker.v2();
                    }

                    final boolean synced = translog.ensureSynced(location, processGlobalCheckpoint);
                    if (synced) {
                        revisitIndexDeletionPolicyOnTranslogSynced();
                    }
                } catch (AlreadyClosedException ex) {
                    // that's fine since we already synced everything on engine close - this also is conform with the methods
                    // documentation
                } catch (IOException ex) { // if this fails we are in deep shit - fail the request
                    logger.debug("failed to sync translog", ex);
                    throw ex;
                }
            }
        };
    }

    @Override
    public void asyncEnsureTranslogSynced(Translog.Location location, Consumer<Exception> listener) {
        translogSyncProcessor.put(new Tuple<>(SequenceNumbers.NO_OPS_PERFORMED, location), listener);
    }

    @Override
    public void asyncEnsureGlobalCheckpointSynced(long globalCheckpoint, Consumer<Exception> listener) {
        translogSyncProcessor.put(new Tuple<>(globalCheckpoint, Translog.Location.EMPTY), listener);
    }

    @Override
    public void syncTranslog() throws IOException {
        translog.sync();
        revisitIndexDeletionPolicyOnTranslogSynced();
    }

    @Override
    public TranslogStats getTranslogStats() {
        return getTranslog().stats();
    }

    @Override
    public Translog.Location getTranslogLastWriteLocation() {
        return getTranslog().getLastWriteLocation();
    }

    private void revisitIndexDeletionPolicyOnTranslogSynced() throws IOException {
        if (indexDeletionPolicy.hasUnreferencedCommits()) {
            indexWriter.deleteUnusedFiles();
        }
        translog.trimUnreferencedReaders();
    }

    @Override
    public String getHistoryUUID() {
        return historyUUID;
    }

    /** returns the force merge uuid for the engine */
    @Nullable
    public String getForceMergeUUID() {
        return forceMergeUUID;
    }

    /**
     * Records a Lucene-only content change (e.g. reshard cleanup) so the next Lucene commit
     * includes a new {@link Engine#FORCE_MERGE_UUID_KEY} and snapshot shard-state identity changes.
     */
    protected final void onShardContentChanged() {
        this.forceMergeUUID = UUIDs.randomBase64UUID();
    }

    /** Returns how many bytes we are currently moving from indexing buffer to segments on disk */
    @Override
    public long getWritingBytes() {
        return indexWriter.getFlushingBytes() + versionMap.getRefreshingBytes();
    }

    /**
     * Reads the current stored history ID from the IW commit data.
     */
    private static String loadHistoryUUID(Map<String, String> commitData) {
        final String uuid = commitData.get(HISTORY_UUID_KEY);
        if (uuid == null) {
            throw new IllegalStateException("commit doesn't contain history uuid");
        }
        return uuid;
    }

    private ExternalReaderManager createReaderManager(RefreshWarmerListener externalRefreshListener) throws EngineException {
        boolean success = false;
        ElasticsearchDirectoryReader directoryReader = null;
        ElasticsearchReaderManager internalReaderManager = null;
        try {
            try {
                directoryReader = ElasticsearchDirectoryReader.wrap(DirectoryReader.open(indexWriter), shardId);
                internalReaderManager = createInternalReaderManager(directoryReader);
                ExternalReaderManager externalReaderManager = new ExternalReaderManager(internalReaderManager, externalRefreshListener);
                success = true;
                return externalReaderManager;
            } catch (IOException e) {
                maybeFailEngine("start", e);
                try {
                    indexWriter.rollback();
                } catch (IOException inner) { // iw is closed below
                    e.addSuppressed(inner);
                }
                throw new EngineCreationFailureException(shardId, "failed to open reader on writer", e);
            }
        } finally {
            if (success == false) { // release everything we created on a failure
                // make sure that we close the directory reader even if the internal reader manager has failed to initialize
                var reader = internalReaderManager == null ? directoryReader : internalReaderManager;
                IOUtils.closeWhileHandlingException(reader, indexWriter);
            }
        }
    }

    protected ElasticsearchReaderManager createInternalReaderManager(ElasticsearchDirectoryReader directoryReader) {
        return new ElasticsearchReaderManager(directoryReader);
    }

    public final AtomicLong translogGetCount = new AtomicLong(); // number of times realtime get was done on translog
    public final AtomicLong translogInMemorySegmentsCount = new AtomicLong(); // number of times in-memory index needed to be created

    private GetResult getFromTranslog(
        Get get,
        Translog.Index index,
        MappingLookup mappingLookup,
        DocumentParser documentParser,
        Function<Searcher, Searcher> searcherWrapper
    ) throws IOException {
        assert get.isReadFromTranslog();
        translogGetCount.incrementAndGet();
        final DirectoryReader inMemoryReader = TranslogDirectoryReader.create(
            shardId,
            index,
            mappingLookup,
            documentParser,
            config(),
            translogInMemorySegmentsCount::incrementAndGet,
            false
        );
        final Searcher searcher = new Searcher(
            "realtime_get",
            ElasticsearchDirectoryReader.wrap(inMemoryReader, shardId),
            config().getSimilarity(),
            null /*query cache disabled*/,
            TrivialQueryCachingPolicy.NEVER,
            inMemoryReader
        );
        final Searcher wrappedSearcher = searcherWrapper.apply(searcher);
        return getFromSearcher(get, wrappedSearcher, true);
    }

    @Override
    public boolean isDocumentInLiveVersionMap(BytesRef uid) {
        try (Releasable ignore = versionMap.acquireLock(uid)) {
            final var versionValue = getVersionForRead(uid);
            return versionValue != null;
        }
    }

    @Override
    public GetResult get(
        Get get,
        MappingLookup mappingLookup,
        DocumentParser documentParser,
        SplitShardCountSummary splitShardCountSummary,
        Function<Searcher, Searcher> searcherWrapper
    ) {
        try (var ignored = acquireEnsureOpenRef()) {
            if (get.realtime()) {
                VersionValue version;
                try (Releasable ignore = versionMap.acquireLock(get.uid())) {
                    version = getVersionForRead(get.uid());
                }

                var result = realtimeGetUnderLock(
                    get,
                    version,
                    mappingLookup,
                    documentParser,
                    searcherWrapper,
                    REAL_TIME_GET_REFRESH_SOURCE,
                    true
                );
                assert result != null : "real-time get result must not be null";
                return result;
            } else {
                // we expose what has been externally expose in a point in time snapshot via an explicit refresh
                return getFromSearcher(get, acquireSearcher("get", SearcherScope.EXTERNAL, splitShardCountSummary, searcherWrapper), false);
            }
        }
    }

    @Override
    public GetResult getForUpdate(
        Get get,
        MappingLookup mappingLookup,
        DocumentParser documentParser,
        Function<Searcher, Searcher> searcherWrapper
    ) {
        try (var ignored = acquireEnsureOpenRef()) {
            VersionValue version;
            try (Releasable ignore = versionMap.acquireLock(get.uid())) {
                version = getVersionForWrite(get.uid());
            }

            return realtimeGetUnderLock(
                get,
                version,
                mappingLookup,
                documentParser,
                searcherWrapper,
                REAL_TIME_GET_FOR_UPDATE_REFRESH_SOURCE,
                true
            );
        }
    }

    @Override
    public GetResult getFromTranslog(
        Get get,
        MappingLookup mappingLookup,
        DocumentParser documentParser,
        Function<Searcher, Searcher> searcherWrapper
    ) {
        try (var ignored = acquireEnsureOpenRef()) {
            VersionValue version;
            try (Releasable ignore = versionMap.acquireLock(get.uid())) {
                version = getVersionForRead(get.uid());
            }

            return realtimeGetUnderLock(get, version, mappingLookup, documentParser, searcherWrapper, REAL_TIME_GET_REFRESH_SOURCE, false);
        }
    }

    /**
     * @param getFromSearcher indicates whether we also try the internal searcher if not found in translog. In the case where
     * we just started tracking locations in the translog, we always use the internal searcher.
     */
    protected GetResult realtimeGetUnderLock(
        Get get,
        VersionValue versionValue,
        MappingLookup mappingLookup,
        DocumentParser documentParser,
        Function<Searcher, Searcher> searcherWrapper,
        String refreshSource,
        boolean getFromSearcher
    ) {
        assert isDrainedForClose() == false;
        assert get.realtime();
        try {
            boolean getFromSearcherIfNotInTranslog = getFromSearcher;
            if (versionValue != null) {
                /*
                 * Once we've seen the ID in the live version map, in two cases it is still possible not to
                 * be able to follow up with serving the get from the translog:
                 *  1. It is possible that once attempt handling the get, we won't see the doc in the translog
                 *     since it might have been moved out.
                 *     TODO: ideally we should keep around translog entries long enough to cover this case
                 *  2. We might not be tracking translog locations in the live version map (see @link{trackTranslogLocation})
                 *
                 * In these cases, we should always fall back to get the doc from the internal searcher.
                 */

                getFromSearcherIfNotInTranslog = true;
                if (versionValue.isDelete()) {
                    return GetResult.NOT_EXISTS;
                }
                if (get.versionType().isVersionConflictForReads(versionValue.version, get.version())) {
                    throw new VersionConflictEngineException(
                        shardId,
                        "[" + get.id() + "]",
                        get.versionType().explainConflictForReads(versionValue.version, get.version())
                    );
                }
                if (get.getIfSeqNo() != UNASSIGNED_SEQ_NO
                    && (get.getIfSeqNo() != versionValue.seqNo || get.getIfPrimaryTerm() != versionValue.term)) {
                    throw new VersionConflictEngineException(
                        shardId,
                        get.id(),
                        get.getIfSeqNo(),
                        get.getIfPrimaryTerm(),
                        versionValue.seqNo,
                        versionValue.term
                    );
                }
                if (get.isReadFromTranslog()) {
                    final Translog.OperationLocation opLoc = versionValue.getOperationLocation();
                    if (opLoc != null) {
                        try {
                            // rowIndex >= 0 resolves a single row within a batch record; -1 reads a whole record
                            final Translog.Operation operation = translog.readOperation(opLoc.location(), opLoc.rowIndex());
                            if (operation != null) {
                                return getFromTranslog(get, (Translog.Index) operation, mappingLookup, documentParser, searcherWrapper);
                            }
                        } catch (IOException e) {
                            maybeFailEngine("realtime_get", e); // let's check if the translog has failed with a tragic event
                            throw new EngineException(shardId, "failed to read operation from translog", e);
                        }
                    } else {
                        // We need to start tracking translog locations in the live version map.
                        trackTranslogLocation.set(true);
                    }
                }
                assert versionValue.seqNo >= 0 : versionValue;
                refreshIfNeeded(refreshSource, versionValue.seqNo);
            }
            if (getFromSearcherIfNotInTranslog) {
                return getFromSearcher(get, acquireSearcher("realtime_get", SearcherScope.INTERNAL, searcherWrapper), false);
            }
            return null;
        } finally {
            assert isDrainedForClose() == false;
        }
    }

    /**
     * the status of the current doc version in lucene, compared to the version in an incoming
     * operation
     */
    enum OpVsLuceneDocStatus {
        /** the op is more recent than the one that last modified the doc found in lucene*/
        OP_NEWER,
        /** the op is older or the same as the one that last modified the doc found in lucene*/
        OP_STALE_OR_EQUAL,
        /** no doc was found in lucene */
        LUCENE_DOC_NOT_FOUND
    }

    private static OpVsLuceneDocStatus compareOpToVersionMapOnSeqNo(String id, long seqNo, long primaryTerm, VersionValue versionValue) {
        Objects.requireNonNull(versionValue);
        if (seqNo > versionValue.seqNo) {
            return OpVsLuceneDocStatus.OP_NEWER;
        } else if (seqNo == versionValue.seqNo) {
            assert versionValue.term == primaryTerm
                : "primary term not matched; id="
                    + id
                    + " seq_no="
                    + seqNo
                    + " op_term="
                    + primaryTerm
                    + " existing_term="
                    + versionValue.term;
            return OpVsLuceneDocStatus.OP_STALE_OR_EQUAL;
        } else {
            return OpVsLuceneDocStatus.OP_STALE_OR_EQUAL;
        }
    }

    private OpVsLuceneDocStatus compareOpToLuceneDocBasedOnSeqNo(final Operation op) throws IOException {
        assert op.seqNo() != UNASSIGNED_SEQ_NO : "resolving ops based on seq# but no seqNo is found";
        final OpVsLuceneDocStatus status;
        VersionValue versionValue = getVersionForWrite(op.uid());
        assert incrementVersionLookup();
        if (versionValue != null) {
            status = compareOpToVersionMapOnSeqNo(op.id(), op.seqNo(), op.primaryTerm(), versionValue);
        } else {
            // load from index
            assert incrementIndexVersionLookup();
            // On sequence-number-disabled indices, PruningMergePolicy removes the _seq_no doc value of a document once it is fully
            // replicated (its seq_no drops below minRetainedSeqNo). Allow missing seq no so a pruned _seq_no is read as UNASSIGNED_SEQ_NO
            // rather than failing: a pruned document is older than any op that can still reach this path, so the op is correctly
            // OP_NEWER. A retained _seq_no (a document that is not yet fully replicated) is still read and compared, so out-of-order
            // stale writes are correctly rejected instead of overwriting a newer document.
            final boolean allowMissingSeqNo = engineConfig.getIndexSettings().sequenceNumbersDisabled();
            try (Searcher searcher = acquireSearcher("load_seq_no", SearcherScope.INTERNAL)) {
                final DocIdAndSeqNo docAndSeqNo = VersionsAndSeqNoResolver.loadDocIdAndSeqNo(
                    searcher.getIndexReader(),
                    op.uid(),
                    allowMissingSeqNo
                );
                if (docAndSeqNo == null) {
                    status = OpVsLuceneDocStatus.LUCENE_DOC_NOT_FOUND;
                } else if (op.seqNo() > docAndSeqNo.seqNo) {
                    status = OpVsLuceneDocStatus.OP_NEWER;
                } else if (op.seqNo() == docAndSeqNo.seqNo) {
                    assert localCheckpointTracker.hasProcessed(op.seqNo())
                        : "local checkpoint tracker is not updated seq_no=" + op.seqNo() + " id=" + op.id();
                    status = OpVsLuceneDocStatus.OP_STALE_OR_EQUAL;
                } else {
                    status = OpVsLuceneDocStatus.OP_STALE_OR_EQUAL;
                }
            }
        }
        return status;
    }

    /** resolves the current version of the document, returning null if not found */
    private VersionValue resolveDocVersion(final Operation op, boolean loadSeqNo) throws IOException {
        assert incrementVersionLookup(); // used for asserting in tests
        notifyLastDocIdAndVersionLookup();
        VersionValue versionValue = getVersionForWrite(op.uid());
        if (versionValue == null) {
            assert incrementIndexVersionLookup(); // used for asserting in tests
            final DocIdAndVersion docIdAndVersion = performActionWithDirectoryReader(SearcherScope.INTERNAL, directoryReader -> {
                if (engineConfig.getIndexSettings().getMode().isTsdb()) {
                    assert engineConfig.getLeafSorter() == DataStream.TIMESERIES_LEAF_READERS_SORTER;
                    return VersionsAndSeqNoResolver.timeSeriesLoadDocIdAndVersion(
                        directoryReader,
                        op.uid(),
                        op.id(),
                        loadSeqNo,
                        useTsdbSyntheticId
                    );
                } else {
                    return VersionsAndSeqNoResolver.loadDocIdAndVersion(directoryReader, op.uid(), loadSeqNo);
                }
            });
            if (docIdAndVersion != null) {
                versionValue = new IndexVersionValue(null, docIdAndVersion.version, docIdAndVersion.seqNo, docIdAndVersion.primaryTerm);
            }
        } else if (engineConfig.isEnableGcDeletes()
            && versionValue.isDelete()
            && (engineConfig.getThreadPool().relativeTimeInMillis() - ((DeleteVersionValue) versionValue).time) > getGcDeletesInMillis()) {
                versionValue = null;
            }
        return versionValue;
    }

    private VersionValue getVersionForRead(BytesRef id) {
        if (versionMap.isUnsafeForGets()) {
            synchronized (versionMap) {
                if (versionMap.isUnsafeForGets()) {
                    final long safeGeneration = versionMap.safeGenerationForGets(lastCommittedSegmentInfos.getGeneration());
                    if (safeGeneration != -1) {
                        // Every unsafe operation is already contained in a committed generation, so there is nothing
                        // to refresh or flush: gets just need to wait for that generation.
                        lastUnsafeSegmentGenerationForGets.accumulateAndGet(safeGeneration, Math::max);
                    } else {
                        refreshInternalSearcher(REAL_TIME_GET_REFRESH_SOURCE, true);
                        // After the refresh, the doc that triggered it must now be part of the last commit.
                        // In rare cases, there could be other flush cycles completed in between the above line
                        // and the line below which push the last commit generation further. But that's OK.
                        // The invariant here is that doc is available within the generations of commits upto
                        // lastUnsafeSegmentGenerationForGets (inclusive). Therefore, it is ok for it be larger
                        // which means the search shard needs to wait for extra generations and these generations
                        // are guaranteed to happen since they are all committed.
                        lastUnsafeSegmentGenerationForGets.accumulateAndGet(lastCommittedSegmentInfos.getGeneration(), Math::max);
                    }
                }
                versionMap.enforceSafeAccess();
            }
            // Below details are stateless specific.
            // The versionMap can still be unsafe (intentionally) for gets at this point due to the archive being unsafe.
            // There is a gap between a flush and `enforceSafeAccess()` above.
            // Writes that land between these two points will not be in the versionMap since it doesn't enforce safe access yet.
            // But they happened after the flush so they are not in the commit captured by `lastUnsafeSegmentGenerationForGets` either!
            // If there are internal refreshes happening for any reason, they can clear the versionMap
            // and also clear the versionMap unsafe flag.
            // If `getFromTranslog` arrives at this point, it will see the empty map and decide that the get can be served by
            // the search shard. However, this is wrong as established above since `lastUnsafeSegmentGenerationForGets` does not
            // include the needed write.
            // Normally this is resolved by keeping the version in the archive until we know that the search shard
            // is aware of the appropriate generation (and as such it's found in the map).
            // But in this case since the version map was unsafe and there is nothing to be stored in the archive.
        }

        return versionMap.getUnderLock(id);
    }

    private VersionValue getVersionForWrite(BytesRef id) {
        if (versionMap.isUnsafe()) {
            synchronized (versionMap) {
                // We are switching from an unsafe map to a safe map. This might happen concurrently
                // but we only need to do this once since the last operation per ID is to add to the version
                // map so once we pass this point we can safely lookup from the version map.
                if (versionMap.isUnsafe()) {
                    refreshInternalSearcher(UNSAFE_VERSION_MAP_REFRESH_SOURCE, true);
                }
                versionMap.enforceSafeAccess();
            }
        }

        return versionMap.getForWriteUnderLock(id);
    }

    private boolean canOptimizeAddDocument(Index index) {
        if (index.getAutoGeneratedIdTimestamp() != IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP) {
            assert index.getAutoGeneratedIdTimestamp() >= 0
                : "autoGeneratedIdTimestamp must be positive but was: " + index.getAutoGeneratedIdTimestamp();
            return switch (index.origin()) {
                case PRIMARY -> {
                    assert assertPrimaryCanOptimizeAddDocument(index);
                    yield true;
                }
                case PEER_RECOVERY, REPLICA -> {
                    assert index.version() == 1 && index.versionType() == null
                        : "version: " + index.version() + " type: " + index.versionType();
                    yield true;
                }
                case LOCAL_TRANSLOG_RECOVERY, LOCAL_RESET -> {
                    assert index.isRetry();
                    yield true; // allow to optimize in order to update the max safe time stamp
                }
            };
        }
        return false;
    }

    protected boolean assertPrimaryCanOptimizeAddDocument(final Index index) {
        assert (index.version() == Versions.MATCH_DELETED || index.version() == Versions.MATCH_ANY)
            && index.versionType() == VersionType.INTERNAL : "version: " + index.version() + " type: " + index.versionType();
        return true;
    }

    private boolean assertIncomingSequenceNumber(final Operation.Origin origin, final long seqNo) {
        if (origin == Operation.Origin.PRIMARY) {
            assert assertPrimaryIncomingSequenceNumber(origin, seqNo);
        } else {
            // sequence number should be set when operation origin is not primary
            assert seqNo >= 0 : "recovery or replica ops should have an assigned seq no.; origin: " + origin;
        }
        return true;
    }

    protected boolean assertPrimaryIncomingSequenceNumber(final Operation.Origin origin, final long seqNo) {
        // sequence number should not be set when operation origin is primary
        assert seqNo == UNASSIGNED_SEQ_NO : "primary operations must never have an assigned sequence number but was [" + seqNo + "]";
        return true;
    }

    protected long generateSeqNoForOperationOnPrimary(final Operation operation) {
        assert operation.origin() == Operation.Origin.PRIMARY;
        assert operation.seqNo() == UNASSIGNED_SEQ_NO : "ops should not have an assigned seq no. but was: " + operation.seqNo();
        return doGenerateSeqNo();
    }

    protected void advanceMaxSeqNoOfUpdatesOnPrimary(long seqNo) {
        advanceMaxSeqNoOfUpdatesOrDeletes(seqNo);
    }

    protected void advanceMaxSeqNoOfDeletesOnPrimary(long seqNo) {
        advanceMaxSeqNoOfUpdatesOrDeletes(seqNo);
    }

    /**
     * Generate a sequence number.
     *
     * @return the sequence number
     */
    long doGenerateSeqNo() {
        return localCheckpointTracker.generateSeqNo();
    }

    /**
     * Atomically reserve {@code count} contiguous sequence numbers and return the first.
     * The caller owns {@code [result, result + count - 1]}.
     *
     * @param count the number of sequence numbers to reserve; must be positive
     * @return the first (lowest) sequence number in the reserved range
     */
    protected long doGenerateSeqNos(int count) {
        return localCheckpointTracker.generateSeqNos(count);
    }

    @Override
    public IndexResult index(Index index) throws IOException {
        final boolean doThrottle = index.origin().isRecovery() == false;
        try (var ignored1 = acquireEnsureOpenRef()) {
            assert assertIncomingSequenceNumber(index.origin(), index.seqNo());
            int reservedDocs = 0;
            try (
                Releasable ignored = versionMap.acquireLock(index.uid());
                Releasable indexThrottle = doThrottle ? throttle.acquireThrottle() : () -> {}
            ) {
                lastWriteNanos = index.startTime();
                /* A NOTE ABOUT APPEND ONLY OPTIMIZATIONS:
                 * if we have an autoGeneratedID that comes into the engine we can potentially optimize
                 * and just use addDocument instead of updateDocument and skip the entire version and index lookupVersion across the board.
                 * Yet, we have to deal with multiple document delivery, for this we use a property of the document that is added
                 * to detect if it has potentially been added before. We use the documents timestamp for this since it's something
                 * that:
                 *  - doesn't change per document
                 *  - is preserved in the transaction log
                 *  - and is assigned before we start to index / replicate
                 * NOTE: it's not important for this timestamp to be consistent across nodes etc. it's just a number that is in the common
                 * case increasing and can be used in the failure case when we retry and resent documents to establish a happens before
                 * relationship. For instance:
                 *  - doc A has autoGeneratedIdTimestamp = 10, isRetry = false
                 *  - doc B has autoGeneratedIdTimestamp = 9, isRetry = false
                 *
                 *  while both docs are in flight, we disconnect on one node, reconnect and send doc A again
                 *  - now doc A' has autoGeneratedIdTimestamp = 10, isRetry = true
                 *
                 *  if A' arrives on the shard first we update maxUnsafeAutoIdTimestamp to 10 and use update document. All subsequent
                 *  documents that arrive (A and B) will also use updateDocument since their timestamps are less than
                 *  maxUnsafeAutoIdTimestamp. While this is not strictly needed for doc B it is just much simpler to implement since it
                 *  will just de-optimize some doc in the worst case.
                 *
                 *  if A arrives on the shard first we use addDocument since maxUnsafeAutoIdTimestamp is < 10. A` will then just be skipped
                 *  or calls updateDocument.
                 */
                final IndexingStrategy plan = indexingStrategyForOperation(index);
                reservedDocs = plan.reservedDocs;

                final IndexResult indexResult;
                if (plan.earlyResultOnPreflightError.isPresent()) {
                    assert index.origin() == Operation.Origin.PRIMARY : index.origin();
                    indexResult = plan.earlyResultOnPreflightError.get();
                    assert indexResult.getResultType() == Result.Type.FAILURE : indexResult.getResultType();
                } else {
                    // generate or register sequence number
                    if (index.origin() == Operation.Origin.PRIMARY) {
                        index = new Index(
                            index.uid(),
                            index.parsedDoc(),
                            generateSeqNoForOperationOnPrimary(index),
                            index.primaryTerm(),
                            index.version(),
                            index.versionType(),
                            index.origin(),
                            index.startTime(),
                            index.getAutoGeneratedIdTimestamp(),
                            index.isRetry(),
                            index.getIfSeqNo(),
                            index.getIfPrimaryTerm()
                        );

                        final boolean toAppend = plan.indexIntoLucene && plan.useLuceneUpdateDocument == false;
                        if (toAppend == false) {
                            advanceMaxSeqNoOfUpdatesOnPrimary(index.seqNo());
                        }
                    } else {
                        advanceMaxSeqNo(index.seqNo());
                    }

                    assert index.seqNo() >= 0 : "ops should have an assigned seq no.; origin: " + index.origin();

                    if (plan.indexIntoLucene || plan.addStaleOpToLucene) {
                        indexResult = indexIntoLucene(index, plan);
                    } else {
                        indexResult = new IndexResult(
                            plan.versionForIndexing,
                            index.primaryTerm(),
                            index.seqNo(),
                            plan.currentNotFoundOrDeleted,
                            index.id()
                        );
                    }
                }
                if (index.origin().isFromTranslog() == false) {
                    final Translog.Location location;
                    if (indexResult.getResultType() == Result.Type.SUCCESS) {
                        location = translog.add(new Translog.Index(index, indexResult));
                    } else if (indexResult.getSeqNo() != UNASSIGNED_SEQ_NO) {
                        // if we have document failure, record it as a no-op in the translog and Lucene with the generated seq_no
                        final NoOp noOp = new NoOp(
                            indexResult.getSeqNo(),
                            index.primaryTerm(),
                            index.origin(),
                            index.startTime(),
                            indexResult.getFailure().toString()
                        );
                        location = innerNoOp(noOp).getTranslogLocation();
                    } else {
                        location = null;
                    }
                    indexResult.setTranslogLocation(location);
                }
                if (plan.indexIntoLucene && indexResult.getResultType() == Result.Type.SUCCESS) {
                    final Translog.Location translogLocation = trackTranslogLocation.get() ? indexResult.getTranslogLocation() : null;
                    final IndexVersionValue version = new IndexVersionValue(
                        translogLocation == null ? null : new Translog.OperationLocation(translogLocation),
                        plan.versionForIndexing,
                        index.seqNo(),
                        index.primaryTerm()
                    );
                    // Even though we have already called enforceSafeAccess() on the version map, we might still be in the unsafe mode
                    // if we had a refresh happen since then. See https://github.com/elastic/elasticsearch/issues/149677
                    // We work around this unexpected behaviour by unconditionally putting the version into the version map when we know we
                    // called enforceSafeAccess.
                    if (plan.enforceSafeAccessCalled && liveVersionMapArchive != LiveVersionMapArchive.NOOP_ARCHIVE) {
                        versionMap.putIndexUnderLock(index.uid(), version);
                    } else {
                        versionMap.maybePutIndexUnderLock(index.uid(), version);
                    }
                }
                localCheckpointTracker.markSeqNoAsProcessed(indexResult.getSeqNo());
                if (indexResult.getTranslogLocation() == null) {
                    // the op is coming from the translog (and is hence persisted already) or it does not have a sequence number
                    assert index.origin().isFromTranslog() || indexResult.getSeqNo() == UNASSIGNED_SEQ_NO;
                    localCheckpointTracker.markSeqNoAsPersisted(indexResult.getSeqNo());
                }
                indexResult.setTook(relativeTimeInNanosSupplier.getAsLong() - index.startTime());
                indexResult.freeze();
                return indexResult;
            } finally {
                releaseInFlightDocs(reservedDocs);
            }
        } catch (RuntimeException | IOException e) {
            try {
                if (e instanceof AlreadyClosedException == false && treatDocumentFailureAsTragicError(index)) {
                    failEngine("index id[" + index.id() + "] origin[" + index.origin() + "] seq#[" + index.seqNo() + "]", e);
                } else {
                    maybeFailEngine("index id[" + index.id() + "] origin[" + index.origin() + "] seq#[" + index.seqNo() + "]", e);
                }
            } catch (Exception inner) {
                e.addSuppressed(inner);
            }
            throw e;
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * The batch is processed in sub-batches, runs of operations whose uid locks could be acquired together. Document
     * failures become failed results (and no-ops once a sequence number was assigned). An exception thrown while a
     * sub-batch is still being planned, before any sequence number was reserved for it, stops the batch and becomes the
     * result of this and every later operation while the engine stays open; an exception thrown once the sequence
     * numbers were reserved fails the engine. See {@link #processSubBatch}.
     */
    @Override
    public List<IndexResult> indexBatch(EngineBatch engineBatch) throws IOException {
        final IndexOperationBatch indexBatch = engineBatch.batch();
        try (var ignored = acquireEnsureOpenRef()) {
            final boolean isRecovery = indexBatch.origin().isRecovery();
            final int batchSize = indexBatch.docCount();
            final IndexResult[] allResults = new IndexResult[batchSize];
            // Every sub-batch cuts its operations and its Lucene columns off these, in order.
            final IndexOperationBatch.BatchSlicer operationSlicer = indexBatch.slicer();
            final Slicer<MappedColumns> columnSlicer = engineBatch.columns().slicer();

            int idx = 0;
            while (idx < batchSize) {
                final boolean doThrottle = isRecovery == false;
                final List<Releasable> locks = new ArrayList<>();
                int subBatchCount = 0;
                // TODO: Consider only throttling per batch opposed to sub-batch
                try (Releasable indexThrottle = doThrottle ? throttle.acquireThrottle() : () -> {}) {
                    // Blocking acquire for the first operation
                    locks.add(versionMap.acquireLock(indexBatch.uid(idx)));
                    subBatchCount++;

                    // Try-acquire later operations in order; stop at the first failure
                    for (int i = idx + 1; i < batchSize; i++) {
                        Releasable lock = versionMap.tryAcquireLock(indexBatch.uid(i));
                        if (lock == null) {
                            break;
                        }
                        locks.add(lock);
                        subBatchCount++;
                    }

                    assert assertNoDuplicateUidsInSubBatch(indexBatch, idx, subBatchCount);
                    final IndexOperationBatch subBatch = operationSlicer.slice(subBatchCount, relativeTimeInNanosSupplier.getAsLong());
                    final MappedColumns subBatchColumns = columnSlicer.slice(subBatchCount);
                    processSubBatch(idx, subBatch, subBatchColumns, allResults);
                } catch (RuntimeException | IOException e) {
                    if (engineSurvived(e) == false) {
                        throw e;
                    }
                    // processSubBatch fails the engine for anything that escapes after its sequence numbers were reserved,
                    // so the engine is only open here if the sub-batch failed while being planned and nothing was consumed
                    // for it: stop the batch, the exception is the result of this and every later operation
                    abortBatch(idx, indexBatch, allResults, e);
                    break;
                } finally {
                    for (Releasable lock : locks) {
                        lock.close();
                    }
                }

                idx += subBatchCount;
            }

            return Arrays.asList(allResults);
        }
    }

    private static boolean assertNoDuplicateUidsInSubBatch(IndexOperationBatch batch, int subBatchIdx, int subBatchSize) {
        final Set<BytesRef> seenUids = HashSet.newHashSet(subBatchSize);
        for (int i = subBatchIdx; i < subBatchIdx + subBatchSize; i++) {
            final BytesRef uid = batch.uid(i);
            if (seenUids.add(uid) == false) {
                throw new AssertionError(
                    "Duplicate uid [" + batch.id(i) + "] in sub-batch at index " + i + " — this indicates a bug in the version lock"
                );
            }
        }
        return true;
    }

    private void failOnTragicEvent(IndexOperationBatch subBatch, Exception e) {
        try {
            if (e instanceof AlreadyClosedException == false && treatDocumentFailureAsTragicError(subBatch.origin())) {
                failEngine(describe(subBatch), e);
            } else {
                maybeFailEngine(describe(subBatch), e);
            }
        } catch (Exception inner) {
            e.addSuppressed(inner);
        }
    }

    private boolean engineSurvived(Exception e) {
        return e instanceof AlreadyClosedException == false && failedEngine.get() == null && isClosed.get() == false;
    }

    private static String describe(IndexOperationBatch subBatch) {
        final int last = subBatch.docCount() - 1;
        return "index batch origin["
            + subBatch.origin()
            + "] ids["
            + subBatch.id(0)
            + ".."
            + subBatch.id(last)
            + "] seq#["
            + subBatch.seqNo(0)
            + ".."
            + subBatch.seqNo(last)
            + "]";
    }

    private void abortBatch(int firstIdx, IndexOperationBatch batch, IndexResult[] allResults, Exception e) {
        logger.warn(
            () -> format(
                "stopping index batch origin[%s] at operation [%d] of [%d]; the remaining operations are failed",
                batch.origin(),
                firstIdx,
                batch.docCount()
            ),
            e
        );
        final long took = relativeTimeInNanosSupplier.getAsLong() - batch.startTime();
        for (int i = firstIdx; i < batch.docCount(); i++) {
            assert allResults[i] == null : "operation [" + i + "] already has a result";
            final IndexResult result = IndexResult.batchAborted(e, batch.primaryTerm(), batch.id(i));
            result.setTook(took);
            result.freeze();
            allResults[i] = result;
        }
    }

    /**
     * Returns true if any doc in this sub-batch requires Lucene update or stale-op semantics, or has nested children, which
     * the columnar {@code addBatch} path cannot express. The entire sub-batch must then fall back to
     * the row path.
     */
    private static boolean requiresRowPath(MappedColumns colSlice, IndexingStrategy[] plans, int subBatchSize) {
        if (colSlice.hasChildren()) {
            return true;
        }
        for (int i = 0; i < subBatchSize; i++) {
            final IndexingStrategy plan = plans[i];
            if (plan.useLuceneUpdateDocument || plan.addStaleOpToLucene) {
                return true;
            }
        }
        return false;
    }

    /**
     * Builds a filter bitset that identifies which docs in this sub-batch should be written to
     * Lucene via {@code addBatch}. Docs with preflight errors ({@code allResults[i] != null}) and
     * no-op docs ({@code indexIntoLucene == false}) are excluded. Returns {@code null} when every
     * doc is eligible and no filter is needed.
     * <p>
     * Must only be called when {@link #requiresRowPath} returns false.
     */
    // n.b. the discerning eye will notice that this very much echoes the implementation of EscfColumn.windowValidity
    @Nullable
    private static FixedBitSet buildColumnBatchFilter(
        MappedColumns colSlice,
        IndexingStrategy[] plans,
        IndexResult[] allResults,
        int subBatchIdx,
        int subBatchSize
    ) {
        assert requiresRowPath(colSlice, plans, subBatchSize) == false;
        FixedBitSet filter = null; // assume we don't have to allocate by default
        for (int i = 0; i < subBatchSize; i++) {
            if (allResults[subBatchIdx + i] == null && plans[i].indexIntoLucene) {
                if (filter != null) {
                    filter.set(i);
                }
            } else {
                if (filter == null) { // actually have to allocate
                    filter = new FixedBitSet(subBatchSize);
                    filter.set(0, i); // everything was implicitly included, but now we have to be explicit
                }
            }
        }
        return filter;
    }

    private void indexColumnSubBatch(
        MappedColumns colSlice,
        IndexOperationBatch subBatch,
        IndexingStrategy[] plans,
        int subBatchIdx,
        int subBatchSize,
        long[] assignedSeqNos,
        IndexResult[] allResults
    ) throws IOException {
        try {
            indexWriter.addBatch(colSlice.toColumnBatch());
            for (int i = 0; i < subBatchSize; i++) {
                if (allResults[subBatchIdx + i] != null) {
                    continue; // preflight error already set; don't overwrite
                }
                final IndexingStrategy plan = plans[i];
                allResults[subBatchIdx + i] = new IndexResult(
                    plan.versionForIndexing,
                    subBatch.primaryTerm(),
                    assignedSeqNos[i],
                    plan.currentNotFoundOrDeleted,
                    subBatch.id(i)
                );
            }
        } catch (Exception ex) {
            if (ex instanceof AlreadyClosedException == false
                && indexWriter.getTragicException() == null
                && treatDocumentFailureAsTragicError(subBatch.origin()) == false) {
                for (int i = 0; i < subBatchSize; i++) {
                    if (allResults[subBatchIdx + i] == null) {
                        allResults[subBatchIdx + i] = new IndexResult(
                            ex,
                            Versions.MATCH_ANY,
                            subBatch.primaryTerm(),
                            assignedSeqNos[i],
                            subBatch.id(i)
                        );
                    }
                }
            } else {
                throw ex;
            }
        }
    }

    private void indexColumnRowSubBatch(
        MappedColumns colSlice,
        IndexOperationBatch subBatch,
        IndexingStrategy[] plans,
        int subBatchIdx,
        int subBatchSize,
        long[] assignedSeqNos,
        IndexResult[] allResults
    ) throws IOException {
        // A document with nested children is a block of Lucene documents, children first; Lucene indexes a block together.
        final MappedColumns.BlockCursor blocks = colSlice.blockCursor();

        for (int i = 0; i < subBatchSize; i++) {
            // advance() must be called unconditionally to keep all column cursors correctly positioned,
            // even for documents that will not be written to Lucene.
            final List<LuceneDocument> block = blocks.advance();

            final int originalIdx = subBatchIdx + i;
            if (allResults[originalIdx] != null) {
                // Early result already set (e.g. preflight error) — skip Lucene write.
                continue;
            }
            final IndexingStrategy plan = plans[i];
            // toIndexOp reads seqNo/primaryTerm from the aliased byte arrays, which have been stamped
            // via colSlice.setSeqNo / fillPrimaryTerm before this method is called.
            final Index op = subBatch.toIndexOp(i);

            if (plan.indexIntoLucene || plan.addStaleOpToLucene) {
                allResults[originalIdx] = writeLuceneDocuments(op, plan, block);
            } else {
                allResults[originalIdx] = new IndexResult(
                    plan.versionForIndexing,
                    subBatch.primaryTerm(),
                    assignedSeqNos[i],
                    plan.currentNotFoundOrDeleted,
                    subBatch.id(i)
                );
            }
        }
    }

    private void processSubBatch(int subBatchIdx, IndexOperationBatch subBatch, MappedColumns colSlice, IndexResult[] allResults)
        throws IOException {
        final int subBatchSize = subBatch.docCount();
        final boolean fromTranslog = subBatch.origin().isFromTranslog();
        final Operation.Origin origin = subBatch.origin();
        final long primaryTerm = subBatch.primaryTerm();
        final IndexingStrategy[] plans = new IndexingStrategy[subBatchSize];
        // Tracks assigned sequence numbers; set in the seqNo-assignment loop below.
        final long[] assignedSeqNos = new long[subBatchSize];

        // Indexing Plan
        int reservedDocs = 0;
        int opsWithPreflightErrors = 0;
        long firstPrimarySeqNo = -1;
        try {
            // startTime is batch-uniform; advance the write-nanos marker once.
            if (subBatch.startTime() - lastWriteNanos > 0) {
                lastWriteNanos = subBatch.startTime();
            }

            // Validate incoming seqNos (asserts only; origin/primaryTerm are batch-uniform by construction)
            for (int i = 0; i < subBatchSize; i++) {
                assert assertIncomingSequenceNumber(origin, subBatch.seqNo(i));
            }

            if (origin == Operation.Origin.PRIMARY) {
                // Primary: resolve all version IDs in a single Lucene reader acquisition, then plan.
                final IndexingStrategy[] batchPlans = planPrimarySubBatch(subBatch, colSlice, subBatchSize);
                for (int i = 0; i < subBatchSize; i++) {
                    plans[i] = batchPlans[i];
                    reservedDocs += plans[i].reservedDocs;
                    if (plans[i].earlyResultOnPreflightError.isPresent()) {
                        opsWithPreflightErrors++;
                    }
                }
            } else {
                for (int i = 0; i < subBatchSize; i++) {
                    plans[i] = planIndexingAsNonPrimary(subBatch.toIndexOp(i));
                    reservedDocs += plans[i].reservedDocs;
                }
            }

            // Reserve all sequence numbers for primary ops atomically up front (before any Lucene
            // writes). Skipped when every op is a preflight error. This is the point of no return for the sub-batch.
            final int seqNoCount = subBatchSize - opsWithPreflightErrors;
            if (origin == Operation.Origin.PRIMARY && seqNoCount > 0) {
                firstPrimarySeqNo = doGenerateSeqNos(seqNoCount);
            }
        } catch (RuntimeException | IOException e) {
            // the same two classes as the catch in index(Index): they are what the engine classifies, an Error propagates untouched
            failOnTragicEvent(subBatch, e);
            throw e;
        }

        // Apply; the sequence numbers are reserved from here on
        try {
            long seqNoToBeMarkedSeen = SequenceNumbers.NO_OPS_PERFORMED;
            int batchSeqNoIdx = 0;
            for (int i = 0; i < subBatchSize; i++) {
                final IndexingStrategy plan = plans[i];

                if (plan.earlyResultOnPreflightError.isPresent()) {
                    assert origin == Operation.Origin.PRIMARY : origin;
                    IndexResult indexResult = plan.earlyResultOnPreflightError.get();
                    allResults[subBatchIdx + i] = indexResult;
                    assert indexResult.getResultType() == Result.Type.FAILURE : indexResult.getResultType();
                    continue;
                }

                if (origin == Operation.Origin.PRIMARY) {
                    final long seqNo = firstPrimarySeqNo + batchSeqNoIdx++;
                    assignedSeqNos[i] = seqNo;
                    final boolean toAppend = plan.indexIntoLucene && plan.useLuceneUpdateDocument == false;
                    if (toAppend == false) {
                        advanceMaxSeqNoOfUpdatesOnPrimary(seqNo);
                    }
                } else {
                    assignedSeqNos[i] = subBatch.seqNo(i);
                    seqNoToBeMarkedSeen = Math.max(seqNoToBeMarkedSeen, assignedSeqNos[i]);
                }

                assert assignedSeqNos[i] >= 0 : "ops should have an assigned seq no.; origin: " + origin;
            }
            if (seqNoToBeMarkedSeen != SequenceNumbers.NO_OPS_PERFORMED) {
                advanceMaxSeqNo(seqNoToBeMarkedSeen);
            }

            // Lucene
            colSlice.fillPrimaryTerm(primaryTerm);
            for (int i = 0; i < subBatchSize; i++) {
                if (allResults[subBatchIdx + i] == null) {
                    colSlice.setSeqNo(i, assignedSeqNos[i]);
                    colSlice.setVersion(i, plans[i].versionForIndexing);
                }
            }
            if (requiresRowPath(colSlice, plans, subBatchSize)) {
                // Sub-batch contains a doc needing update or stale-op semantics, or with nested children; fall back to per-doc row path.
                indexColumnRowSubBatch(colSlice, subBatch, plans, subBatchIdx, subBatchSize, assignedSeqNos, allResults);
            } else {
                final FixedBitSet filter = buildColumnBatchFilter(colSlice, plans, allResults, subBatchIdx, subBatchSize);
                if (filter != null && filter.cardinality() == 0) {
                    // Every doc is excluded (all have preflight errors or indexIntoLucene == false).
                    // No Lucene write is needed; set any remaining results directly.
                    for (int i = 0; i < subBatchSize; i++) {
                        if (allResults[subBatchIdx + i] == null) {
                            final IndexingStrategy plan = plans[i];
                            allResults[subBatchIdx + i] = new IndexResult(
                                plan.versionForIndexing,
                                subBatch.primaryTerm(),
                                assignedSeqNos[i],
                                plan.currentNotFoundOrDeleted,
                                subBatch.id(i)
                            );
                        }
                    }
                } else {
                    final MappedColumns batchSlice = filter != null ? colSlice.withFilter(filter) : colSlice;
                    indexColumnSubBatch(batchSlice, subBatch, plans, subBatchIdx, subBatchSize, assignedSeqNos, allResults);
                }
            }

            // Translog
            final Translog.Location batchLocation;
            if (fromTranslog == false) {
                final byte[] rowStatuses = new byte[subBatchSize];
                String[] noOpReasons = null;
                int translogOps = 0;
                for (int i = 0; i < subBatchSize; i++) {
                    final IndexResult result = allResults[subBatchIdx + i];
                    assert origin.isFromTranslog() == false;
                    if (result.getResultType() == Result.Type.SUCCESS) {
                        rowStatuses[i] = IndexOperationBatch.TranslogRecord.ROW_INDEXED;
                        translogOps++;
                    } else if (result.getSeqNo() != UNASSIGNED_SEQ_NO) {
                        final long seqNo = result.getSeqNo();
                        final String reason = result.getFailure().toString();
                        try (Releasable ignored = noOpKeyedLock.acquire(seqNo)) {
                            applyNoOpToLucene(new NoOp(seqNo, primaryTerm, origin, subBatch.startTime(), reason));
                        }
                        rowStatuses[i] = IndexOperationBatch.TranslogRecord.ROW_NO_OP;
                        if (noOpReasons == null) {
                            noOpReasons = new String[subBatchSize];
                        }
                        noOpReasons[i] = reason;
                        translogOps++;
                    } else {
                        // preflight failure with UNASSIGNED_SEQ_NO, matching single-op behavior
                        rowStatuses[i] = IndexOperationBatch.TranslogRecord.ROW_PREFLIGHT_ERROR;
                    }
                }
                batchLocation = translogOps == 0 ? null : translog.add(subBatch.toTranslogRecord(rowStatuses, noOpReasons));
            } else {
                batchLocation = null;
            }

            // Update versionMap and checkpoint tracker
            for (int i = 0; i < subBatchSize; i++) {
                final IndexingStrategy plan = plans[i];
                final IndexResult result = allResults[subBatchIdx + i];
                final boolean isSuccess = result.getResultType() == Result.Type.SUCCESS;

                if (fromTranslog == false) {
                    final boolean hasEntry = isSuccess || result.getSeqNo() != UNASSIGNED_SEQ_NO;
                    result.setTranslogLocation(hasEntry ? batchLocation : null);
                }

                if (plan.indexIntoLucene && isSuccess) {
                    // batchLocation is the whole-record Location; the row index lives in the OperationLocation wrapper
                    final Translog.OperationLocation operationLocation = (trackTranslogLocation.get() && batchLocation != null)
                        ? new Translog.OperationLocation(batchLocation, i)
                        : null;
                    final IndexVersionValue version = new IndexVersionValue(
                        operationLocation,
                        plan.versionForIndexing,
                        assignedSeqNos[i],
                        primaryTerm
                    );
                    // Even though we have already called enforceSafeAccess() on the version map, we might still be in the unsafe mode
                    // if we had a refresh happen since then. See https://github.com/elastic/elasticsearch/issues/149677
                    if (plan.enforceSafeAccessCalled && liveVersionMapArchive != LiveVersionMapArchive.NOOP_ARCHIVE) {
                        versionMap.putIndexUnderLock(subBatch.uid(i), version);
                    } else {
                        versionMap.maybePutIndexUnderLock(subBatch.uid(i), version);
                    }
                }
                // TODO: Batch Optimize the processed seqNo
                localCheckpointTracker.markSeqNoAsProcessed(result.getSeqNo());
                if (result.getTranslogLocation() == null) {
                    // the op is coming from the translog (and is hence persisted already) or it does not have a sequence number
                    assert origin.isFromTranslog() || result.getSeqNo() == UNASSIGNED_SEQ_NO;
                    // TODO: Batch Optimize the persisted seqNo
                    localCheckpointTracker.markSeqNoAsPersisted(result.getSeqNo());
                }

                // TODO: Add a BatchResult which contains the item level results but has a top level took time
                result.setTook((relativeTimeInNanosSupplier.getAsLong() - subBatch.startTime()) / subBatchSize);
                result.freeze();
            }
        } catch (RuntimeException | IOException e) {
            failOnTragicEvent(subBatch, e);
            if (engineSurvived(e)) {
                failEngine(describe(subBatch) + " did not complete after its sequence numbers were reserved", e);
            }
            throw e;
        } finally {
            releaseInFlightDocs(reservedDocs);
        }
    }

    /**
     * Resolves version IDs for all primary operations in a sub-batch and produces an {@link IndexingStrategy} for each.
     * <p>
     * versionMap lookups are performed per operation, but any operations that miss the versionMap are resolved in a
     * single {@link #performActionWithDirectoryReader} call, amortizing reader acquisition overhead across the batch.
     */
    private IndexingStrategy[] planPrimarySubBatch(IndexOperationBatch subBatch, MappedColumns colSlice, int count) {
        final VersionValue[] resolvedVersions = new VersionValue[count];
        final boolean[] optimizeAppendOnly = new boolean[count];
        final boolean[] needsLucene = new boolean[count];
        boolean anyNeedsVersionLookup = false;
        boolean anyNeedsLucene = false;
        boolean enforceSafeAccessCalled = false;

        // Phase 1: per-op fast-path check and versionMap lookups
        for (int i = 0; i < count; i++) {
            final Index op = subBatch.toIndexOp(i);
            if (canOptimizeAddDocument(op) && mayHaveBeenIndexedBefore(op) == false) {
                optimizeAppendOnly[i] = true;
                continue;
            }
            if (sequenceNumbersAreDisabled()
                && subBatch.ifSeqNo(i) != UNASSIGNED_SEQ_NO
                && subBatch.ifPrimaryTerm(i) != UNASSIGNED_PRIMARY_TERM) {
                // will be handled as an early return in planIndexingAsPrimaryWithVersion
                continue;
            }
            anyNeedsVersionLookup = true;
            assert incrementVersionLookup();
            notifyLastDocIdAndVersionLookup();
            VersionValue v = getVersionForWrite(subBatch.uid(i));
            if (v == null) {
                // genuine versionMap miss: must go to Lucene
                assert incrementIndexVersionLookup();
                needsLucene[i] = true;
                anyNeedsLucene = true;
            } else if (v.isDelete()
                && engineConfig.isEnableGcDeletes()
                && (engineConfig.getThreadPool().relativeTimeInMillis() - ((DeleteVersionValue) v).time) > getGcDeletesInMillis()) {
                    // GC-expired tombstone: treat as not found without a Lucene lookup, matching resolveDocVersion
                } else {
                    resolvedVersions[i] = v;
                }
        }

        if (anyNeedsVersionLookup) {
            versionMap.enforceSafeAccess();
            enforceSafeAccessCalled = true;
        }

        // Phase 2: single Lucene reader acquisition for all versionMap misses.
        // Collect misses into flat arrays and resolve them all in one sorted segment scan.
        if (anyNeedsLucene) {
            final boolean isTimeSeries = engineConfig.getIndexSettings().getMode().isTsdb();
            int luceneCount = 0;
            for (int i = 0; i < count; i++) {
                if (needsLucene[i]) luceneCount++;
            }
            final BytesRef[] luceneUids = new BytesRef[luceneCount];
            final String[] luceneIds = isTimeSeries ? new String[luceneCount] : null;
            final boolean[] luceneLoadSeqNo = new boolean[luceneCount];
            final int[] luceneToSubBatch = new int[luceneCount];
            for (int i = 0, k = 0; i < count; i++) {
                if (needsLucene[i]) {
                    luceneUids[k] = subBatch.uid(i);
                    luceneLoadSeqNo[k] = subBatch.ifSeqNo(i) != UNASSIGNED_SEQ_NO;
                    luceneToSubBatch[k] = i;
                    if (luceneIds != null) {
                        luceneIds[k] = subBatch.id(i);
                    }
                    k++;
                }
            }
            final DocIdAndVersion[] luceneResults = new DocIdAndVersion[luceneCount];
            performActionWithDirectoryReader(SearcherScope.INTERNAL, reader -> {
                if (isTimeSeries) {
                    assert engineConfig.getLeafSorter() == DataStream.TIMESERIES_LEAF_READERS_SORTER;
                    VersionsAndSeqNoResolver.timeSeriesBatchLoadDocIdAndVersion(
                        reader,
                        luceneUids,
                        luceneIds,
                        useTsdbSyntheticId,
                        luceneLoadSeqNo,
                        luceneResults
                    );
                } else {
                    VersionsAndSeqNoResolver.batchLoadDocIdAndVersion(reader, luceneUids, luceneLoadSeqNo, luceneResults);
                }
                return null;
            });
            for (int k = 0; k < luceneCount; k++) {
                final DocIdAndVersion d = luceneResults[k];
                if (d != null) {
                    resolvedVersions[luceneToSubBatch[k]] = new IndexVersionValue(null, d.version, d.seqNo, d.primaryTerm);
                }
            }
        }

        // Phase 3: build a strategy per op using pre-resolved versions
        final IndexingStrategy[] plans = new IndexingStrategy[count];
        for (int i = 0; i < count; i++) {
            plans[i] = planIndexingAsPrimaryWithVersion(
                subBatch.toIndexOp(i),
                resolvedVersions[i],
                optimizeAppendOnly[i],
                // the document and its nested children, which count against the limit of documents of the shard
                1 + colSlice.childCount(i),
                enforceSafeAccessCalled
            );
        }
        return plans;
    }

    protected IndexingStrategy indexingStrategyForOperation(final Index index) throws IOException {
        if (index.origin() == Operation.Origin.PRIMARY) {
            return planIndexingAsPrimary(index);
        } else {
            // non-primary mode (i.e., replica or recovery)
            return planIndexingAsNonPrimary(index);
        }
    }

    private IndexingStrategy planIndexingAsPrimary(final Index index) throws IOException {
        assert index.origin() == Operation.Origin.PRIMARY : "planing as primary but origin isn't. got " + index.origin();
        final boolean optimizeAppendOnly = canOptimizeAddDocument(index) && mayHaveBeenIndexedBefore(index) == false;
        VersionValue versionValue = null;
        boolean enforceSafeAccessCalled = false;
        if (optimizeAppendOnly == false
            && (sequenceNumbersAreDisabled() == false
                || index.getIfSeqNo() == UNASSIGNED_SEQ_NO
                || index.getIfPrimaryTerm() == UNASSIGNED_PRIMARY_TERM)) {
            versionMap.enforceSafeAccess();
            enforceSafeAccessCalled = true;
            versionValue = resolveDocVersion(index, index.getIfSeqNo() != UNASSIGNED_SEQ_NO);
        }
        return planIndexingAsPrimaryWithVersion(
            index,
            versionValue,
            optimizeAppendOnly,
            index.parsedDoc().docs().size(),
            enforceSafeAccessCalled
        );
    }

    /**
     * Produces an {@link IndexingStrategy} for a primary operation given a pre-resolved version value.
     * <p>
     * Both the per-op path ({@link #planIndexingAsPrimary}) and the batch path ({@link #planPrimarySubBatch})
     * resolve the version before calling this method, so no reader acquisition happens here.
     *
     * @param optimizeAppendOnly true when the operation can use the optimized append-only path and has been
     *                           confirmed (via {@link #mayHaveBeenIndexedBefore}) not to be a retry
     * @param versionValue the resolved version, or null if the document was not found
     */
    private IndexingStrategy planIndexingAsPrimaryWithVersion(
        final Index index,
        final VersionValue versionValue,
        final boolean optimizeAppendOnly,
        final int reservingDocs,
        final boolean enforceSafeAccessCalled
    ) {
        assert index.origin() == Operation.Origin.PRIMARY : "planning as primary but origin is: " + index.origin();
        if (optimizeAppendOnly) {
            final Exception reserveError = tryAcquireInFlightDocs(index, reservingDocs);
            if (reserveError != null) {
                return IndexingStrategy.failAsTooManyDocs(reserveError, index.id());
            } else {
                return IndexingStrategy.optimizedAppendOnly(1L, reservingDocs);
            }
        }

        if (sequenceNumbersAreDisabled()
            && index.getIfSeqNo() != UNASSIGNED_SEQ_NO
            && index.getIfPrimaryTerm() != UNASSIGNED_PRIMARY_TERM) {
            return IndexingStrategy.optimisticConcurrencyControlNotSupported(index.id(), shardId);
        }

        final long currentVersion = versionValue == null ? Versions.NOT_FOUND : versionValue.version;
        final boolean currentNotFoundOrDeleted = versionValue == null || versionValue.isDelete();

        if (index.getIfSeqNo() != UNASSIGNED_SEQ_NO && currentNotFoundOrDeleted) {
            final VersionConflictEngineException e = new VersionConflictEngineException(
                shardId,
                index.id(),
                index.getIfSeqNo(),
                index.getIfPrimaryTerm(),
                UNASSIGNED_SEQ_NO,
                UNASSIGNED_PRIMARY_TERM
            );
            return IndexingStrategy.skipDueToVersionConflict(e, true, currentVersion, index.id());
        }

        if (index.getIfSeqNo() != UNASSIGNED_SEQ_NO
            && (versionValue.seqNo != index.getIfSeqNo() || versionValue.term != index.getIfPrimaryTerm())) {
            final VersionConflictEngineException e = new VersionConflictEngineException(
                shardId,
                index.id(),
                index.getIfSeqNo(),
                index.getIfPrimaryTerm(),
                versionValue.seqNo,
                versionValue.term
            );
            return IndexingStrategy.skipDueToVersionConflict(e, currentNotFoundOrDeleted, currentVersion, index.id());
        }

        if (index.versionType().isVersionConflictForWrites(currentVersion, index.version(), currentNotFoundOrDeleted)) {
            final VersionConflictEngineException e = new VersionConflictEngineException(
                shardId,
                index.parsedDoc().documentDescription(),
                index.versionType().explainConflictForWrites(currentVersion, index.version(), true)
            );
            return IndexingStrategy.skipDueToVersionConflict(e, currentNotFoundOrDeleted, currentVersion, index.id());
        }

        final Exception reserveError = tryAcquireInFlightDocs(index, reservingDocs);
        if (reserveError != null) {
            return IndexingStrategy.failAsTooManyDocs(reserveError, index.id());
        } else {
            return IndexingStrategy.processNormally(
                currentNotFoundOrDeleted,
                canOptimizeAddDocument(index) ? 1L : index.versionType().updateVersion(currentVersion, index.version()),
                reservingDocs,
                enforceSafeAccessCalled
            );
        }
    }

    protected final IndexingStrategy planIndexingAsNonPrimary(Index index) throws IOException {
        assert assertNonPrimaryOrigin(index);
        // needs to maintain the auto_id timestamp in case this replica becomes primary
        if (canOptimizeAddDocument(index)) {
            mayHaveBeenIndexedBefore(index);
        }
        final IndexingStrategy plan;
        // unlike the primary, replicas don't really care to about creation status of documents
        // this allows to ignore the case where a document was found in the live version maps in
        // a delete state and return false for the created flag in favor of code simplicity
        final long maxSeqNoOfUpdatesOrDeletes = getMaxSeqNoOfUpdatesOrDeletes();
        if (hasBeenProcessedBefore(index)) {
            // the operation seq# was processed and thus the same operation was already put into lucene
            // this can happen during recovery where older operations are sent from the translog that are already
            // part of the lucene commit (either from a peer recovery or a local translog)
            // or due to concurrent indexing & recovery. For the former it is important to skip lucene as the operation in
            // question may have been deleted in an out of order op that is not replayed.
            // See testRecoverFromStoreWithOutOfOrderDelete for an example of local recovery
            // See testRecoveryWithOutOfOrderDelete for an example of peer recovery
            plan = IndexingStrategy.processButSkipLucene(false, index.version());
        } else if (maxSeqNoOfUpdatesOrDeletes <= localCheckpointTracker.getProcessedCheckpoint()) {
            // see Engine#getMaxSeqNoOfUpdatesOrDeletes for the explanation of the optimization using sequence numbers
            assert maxSeqNoOfUpdatesOrDeletes < index.seqNo() : index.seqNo() + ">=" + maxSeqNoOfUpdatesOrDeletes;
            plan = IndexingStrategy.optimizedAppendOnly(index.version(), 0);
        } else {
            versionMap.enforceSafeAccess();
            final OpVsLuceneDocStatus opVsLucene = compareOpToLuceneDocBasedOnSeqNo(index);
            if (opVsLucene == OpVsLuceneDocStatus.OP_STALE_OR_EQUAL) {
                plan = IndexingStrategy.processAsStaleOp(index.version(), 0);
            } else {
                // enforceSafeAccess() was called above, so record the version even if the map has turned unsafe since then.
                // In stateless, translog replay advances maxSeqNoOfUpdatesOrDeletes for every op, so replayed ops always take
                // this branch rather than the optimized append-only one above.
                plan = IndexingStrategy.processNormally(opVsLucene == OpVsLuceneDocStatus.LUCENE_DOC_NOT_FOUND, index.version(), 0, true);
            }
        }
        return plan;
    }

    private IndexResult indexIntoLucene(Index index, IndexingStrategy plan) throws IOException {
        assert index.seqNo() >= 0 : "ops should have an assigned seq no.; origin: " + index.origin();
        assert plan.versionForIndexing >= 0 : "version must be set. got " + plan.versionForIndexing;
        assert plan.indexIntoLucene || plan.addStaleOpToLucene;
        /* Update the document's sequence number and primary term; the sequence number here is derived here from either the sequence
         * number service if this is on the primary, or the existing document's sequence number if this is on the replica. The
         * primary term here has already been set, see IndexShard#prepareIndex where the Engine$Index operation is created.
         */
        index.parsedDoc().updateSeqID(index.seqNo(), index.primaryTerm());
        index.parsedDoc().version().setLongValue(plan.versionForIndexing);
        logDocumentsDetails(index.docs(), index.id(), index.uid());
        return writeLuceneDocuments(index, plan, index.docs());
    }

    private IndexResult writeLuceneDocuments(Engine.Index op, IndexingStrategy plan, List<LuceneDocument> docs) throws IOException {
        try {
            if (plan.addStaleOpToLucene) {
                addStaleDocs(docs, indexWriter);
            } else if (plan.useLuceneUpdateDocument) {
                assert assertMaxSeqNoOfUpdatesIsAdvanced(op.uid(), op.seqNo(), true, true);
                updateDocs(op.uid(), docs, indexWriter);
            } else {
                // document does not exist, we can optimize for create, but double check if assertions are running
                assert assertDocDoesNotExist(op, canOptimizeAddDocument(op) == false);
                addDocs(docs, indexWriter);
            }
            return new IndexResult(plan.versionForIndexing, op.primaryTerm(), op.seqNo(), plan.currentNotFoundOrDeleted, op.id());
        } catch (Exception ex) {
            if (ex instanceof AlreadyClosedException == false
                && indexWriter.getTragicException() == null
                && treatDocumentFailureAsTragicError(op) == false) {
                /* There is no tragic event recorded so this must be a document failure.
                 *
                 * The handling inside IW doesn't guarantee that a tragic / aborting exception
                 * will be used as THE tragicEventException since if there are multiple exceptions causing an abort in IW
                 * only one wins. Yet, only the one that wins will also close the IW and in turn fail the engine such that
                 * we can potentially handle the exception before the engine is failed.
                 * Bottom line is that we can only rely on the fact that if it's a document failure then
                 * `indexWriter.getTragicException()` will be null otherwise we have to rethrow and treat it as fatal or rather
                 * non-document failure
                 *
                 * we return a `MATCH_ANY` version to indicate no document was index. The value is
                 * not used anyway
                 */
                return new IndexResult(ex, Versions.MATCH_ANY, op.primaryTerm(), op.seqNo(), op.id());
            } else {
                throw ex;
            }
        }
    }

    private void logDocumentsDetails(List<LuceneDocument> docs, String id, BytesRef uid) {
        if (useTsdbSyntheticId && logger.isTraceEnabled()) {
            for (var doc : docs) {
                logger.trace("indexing document [id: {}, uid: {}]:\n{}\r\n", id, uid, doc.getFields());
            }
        }
    }

    /**
     * Whether we should treat any document failure as tragic error.
     * If we hit any failure while processing an indexing on a replica, we should treat that error as tragic and fail the engine.
     * However, we prefer to fail a request individually (instead of a shard) if we hit a document failure on the primary.
     */
    private static boolean treatDocumentFailureAsTragicError(Index index) {
        return treatDocumentFailureAsTragicError(index.origin());
    }

    private static boolean treatDocumentFailureAsTragicError(Operation.Origin origin) {
        // TODO: can we enable this check for all origins except primary on the leader?
        return origin == Operation.Origin.REPLICA || origin == Operation.Origin.PEER_RECOVERY || origin == Operation.Origin.LOCAL_RESET;
    }

    /**
     * returns true if the indexing operation may have already be processed by this engine.
     * Note that it is OK to rarely return true even if this is not the case. However a `false`
     * return value must always be correct.
     *
     */
    private boolean mayHaveBeenIndexedBefore(Index index) {
        assert canOptimizeAddDocument(index);
        final boolean mayHaveBeenIndexBefore;
        if (index.isRetry()) {
            mayHaveBeenIndexBefore = true;
            updateAutoIdTimestamp(index.getAutoGeneratedIdTimestamp(), true);
            assert maxUnsafeAutoIdTimestamp.get() >= index.getAutoGeneratedIdTimestamp();
        } else {
            // in this case we force
            mayHaveBeenIndexBefore = maxUnsafeAutoIdTimestamp.get() >= index.getAutoGeneratedIdTimestamp();
            updateAutoIdTimestamp(index.getAutoGeneratedIdTimestamp(), false);
        }
        return mayHaveBeenIndexBefore;
    }

    private void addDocs(final List<LuceneDocument> docs, final IndexWriter indexWriter) throws IOException {
        indexWriter.addDocuments(docs);
        numDocAppends.inc(docs.size());
    }

    private void addStaleDocs(final List<LuceneDocument> docs, final IndexWriter indexWriter) throws IOException {
        for (LuceneDocument doc : docs) {
            doc.add(softDeletesField); // soft-deleted every document before adding to Lucene
        }
        if (docs.size() > 1) {
            indexWriter.addDocuments(docs);
        } else {
            indexWriter.addDocument(docs.getFirst());
        }
    }

    protected static final class IndexingStrategy {
        final boolean currentNotFoundOrDeleted;
        final boolean useLuceneUpdateDocument;
        final long versionForIndexing;
        final boolean indexIntoLucene;
        final boolean addStaleOpToLucene;
        final boolean enforceSafeAccessCalled;
        final int reservedDocs;
        final Optional<IndexResult> earlyResultOnPreflightError;

        private IndexingStrategy(
            boolean currentNotFoundOrDeleted,
            boolean useLuceneUpdateDocument,
            boolean indexIntoLucene,
            boolean addStaleOpToLucene,
            boolean enforceSafeAccessCalled,
            long versionForIndexing,
            int reservedDocs,
            IndexResult earlyResultOnPreflightError
        ) {
            assert useLuceneUpdateDocument == false || indexIntoLucene
                : "use lucene update is set to true, but we're not indexing into lucene";
            assert (indexIntoLucene && earlyResultOnPreflightError != null) == false
                : Strings.format(
                    "can only index into lucene or have a preflight result but not both."
                        + " indexIntoLucene: %s, earlyResultOnPreflightError: %s",
                    indexIntoLucene,
                    earlyResultOnPreflightError
                );
            assert reservedDocs == 0 || indexIntoLucene || addStaleOpToLucene : reservedDocs;
            this.currentNotFoundOrDeleted = currentNotFoundOrDeleted;
            this.useLuceneUpdateDocument = useLuceneUpdateDocument;
            this.versionForIndexing = versionForIndexing;
            this.indexIntoLucene = indexIntoLucene;
            this.addStaleOpToLucene = addStaleOpToLucene;
            this.enforceSafeAccessCalled = enforceSafeAccessCalled;
            this.reservedDocs = reservedDocs;
            this.earlyResultOnPreflightError = earlyResultOnPreflightError == null
                ? Optional.empty()
                : Optional.of(earlyResultOnPreflightError);
        }

        static IndexingStrategy optimizedAppendOnly(long versionForIndexing, int reservedDocs) {
            return new IndexingStrategy(true, false, true, false, false, versionForIndexing, reservedDocs, null);
        }

        public static IndexingStrategy skipDueToVersionConflict(
            VersionConflictEngineException e,
            boolean currentNotFoundOrDeleted,
            long currentVersion,
            String id
        ) {
            final IndexResult result = new IndexResult(e, currentVersion, id);
            return new IndexingStrategy(currentNotFoundOrDeleted, false, false, false, false, Versions.NOT_FOUND, 0, result);
        }

        static IndexingStrategy processNormally(
            boolean currentNotFoundOrDeleted,
            long versionForIndexing,
            int reservedDocs,
            boolean enforceSafeAccessCalled
        ) {
            return new IndexingStrategy(
                currentNotFoundOrDeleted,
                currentNotFoundOrDeleted == false,
                true,
                false,
                enforceSafeAccessCalled,
                versionForIndexing,
                reservedDocs,
                null
            );
        }

        public static IndexingStrategy processButSkipLucene(boolean currentNotFoundOrDeleted, long versionForIndexing) {
            return new IndexingStrategy(currentNotFoundOrDeleted, false, false, false, false, versionForIndexing, 0, null);
        }

        static IndexingStrategy processAsStaleOp(long versionForIndexing, int reservedDocs) {
            return new IndexingStrategy(false, false, false, true, false, versionForIndexing, reservedDocs, null);
        }

        static IndexingStrategy failAsTooManyDocs(Exception e, String id) {
            final IndexResult result = new IndexResult(e, Versions.NOT_FOUND, id);
            return new IndexingStrategy(false, false, false, false, false, Versions.NOT_FOUND, 0, result);
        }

        static IndexingStrategy optimisticConcurrencyControlNotSupported(String id, ShardId shardId) {
            final IndexResult result = new IndexResult(new OCCNotSupportedException(shardId), Versions.NOT_FOUND, id);
            return new IndexingStrategy(false, false, false, false, false, Versions.NOT_FOUND, 0, result);
        }
    }

    /**
     * Asserts that the doc in the index operation really doesn't exist
     */
    private boolean assertDocDoesNotExist(final Index index, final boolean allowDeleted) throws IOException {
        // NOTE this uses direct access to the version map since we are in the assertion code where we maintain a secondary
        // map in the version map such that we don't need to refresh if we are unsafe;
        final VersionValue versionValue = versionMap.getVersionForWriteForAssert(index.uid());
        if (versionValue != null) {
            if (versionValue.isDelete() == false || allowDeleted == false) {
                throw new AssertionError("doc [" + index.id() + "] exists in version map (version " + versionValue + ")");
            }
        } else {
            try (Searcher searcher = acquireSearcher("assert doc doesn't exist", SearcherScope.INTERNAL)) {
                searcher.setQueryCache(null); // so that it does not interfere with tests that check caching behavior
                final long docsWithId = searcher.count(new TermQuery(new Term(IdFieldMapper.NAME, index.uid())));
                if (docsWithId > 0) {
                    throw new AssertionError("doc [" + index.id() + "] exists [" + docsWithId + "] times in index");
                }
            }
        }
        return true;
    }

    /// Writes a new version of a document to Lucene using [soft-update semantics][IndexWriter#softUpdateDocument].
    ///
    /// The previous version of the document (matched by `_id`) is atomically marked as soft-deleted
    /// (by setting the [Lucene#SOFT_DELETES_FIELD] doc-values field to `1`) and the new version is written into the current
    /// segment. The old document can then be selectively retained during merges (used for peer-recovery and CCR replay).
    private void updateDocs(final BytesRef uid, final List<LuceneDocument> docs, final IndexWriter indexWriter) throws IOException {
        final Term uidTerm = new Term(IdFieldMapper.NAME, uid);
        if (docs.size() > 1) {
            indexWriter.softUpdateDocuments(uidTerm, docs, softDeletesField);
        } else {
            indexWriter.softUpdateDocument(uidTerm, docs.getFirst(), softDeletesField);
        }
        numDocUpdates.inc(docs.size());
    }

    @Override
    public DeleteResult delete(Delete delete) throws IOException {
        versionMap.enforceSafeAccess();
        assert assertIncomingSequenceNumber(delete.origin(), delete.seqNo());
        final DeleteResult deleteResult;
        int reservedDocs = 0;
        // NOTE: we don't throttle this when merges fall behind because delete-by-id does not create new segments:
        try (var ignored = acquireEnsureOpenRef(); Releasable ignored2 = versionMap.acquireLock(delete.uid())) {
            lastWriteNanos = delete.startTime();
            final DeletionStrategy plan = deletionStrategyForOperation(delete);
            reservedDocs = plan.reservedDocs;
            if (plan.earlyResultOnPreflightError.isPresent()) {
                assert delete.origin() == Operation.Origin.PRIMARY : delete.origin();
                deleteResult = plan.earlyResultOnPreflightError.get();
            } else {
                // generate or register sequence number
                if (delete.origin() == Operation.Origin.PRIMARY) {
                    delete = new Delete(
                        delete.id(),
                        delete.uid(),
                        generateSeqNoForOperationOnPrimary(delete),
                        delete.primaryTerm(),
                        delete.version(),
                        delete.versionType(),
                        delete.origin(),
                        delete.startTime(),
                        delete.getIfSeqNo(),
                        delete.getIfPrimaryTerm()
                    );

                    advanceMaxSeqNoOfDeletesOnPrimary(delete.seqNo());
                } else {
                    advanceMaxSeqNo(delete.seqNo());
                }

                assert delete.seqNo() >= 0 : "ops should have an assigned seq no.; origin: " + delete.origin();

                if (plan.deleteFromLucene || plan.addStaleOpToLucene) {
                    deleteResult = deleteInLucene(delete, plan);
                } else {
                    deleteResult = new DeleteResult(
                        plan.versionOfDeletion,
                        delete.primaryTerm(),
                        delete.seqNo(),
                        plan.currentlyDeleted == false,
                        delete.id()
                    );
                }
                if (plan.deleteFromLucene) {
                    numDocDeletes.inc();
                    versionMap.putDeleteUnderLock(
                        delete.uid(),
                        new DeleteVersionValue(
                            plan.versionOfDeletion,
                            delete.seqNo(),
                            delete.primaryTerm(),
                            engineConfig.getThreadPool().relativeTimeInMillis()
                        )
                    );
                }
            }
            if (delete.origin().isFromTranslog() == false && deleteResult.getResultType() == Result.Type.SUCCESS) {
                final Translog.Location location = translog.add(new Translog.Delete(delete, deleteResult));
                deleteResult.setTranslogLocation(location);
            }
            localCheckpointTracker.markSeqNoAsProcessed(deleteResult.getSeqNo());
            if (deleteResult.getTranslogLocation() == null) {
                // the op is coming from the translog (and is hence persisted already) or does not have a sequence number (version conflict)
                assert delete.origin().isFromTranslog() || deleteResult.getSeqNo() == UNASSIGNED_SEQ_NO;
                localCheckpointTracker.markSeqNoAsPersisted(deleteResult.getSeqNo());
            }
            deleteResult.setTook(System.nanoTime() - delete.startTime());
            deleteResult.freeze();
        } catch (RuntimeException | IOException e) {
            try {
                maybeFailEngine("delete", e);
            } catch (Exception inner) {
                e.addSuppressed(inner);
            }
            throw e;
        } finally {
            releaseInFlightDocs(reservedDocs);
        }
        maybePruneDeletes();
        return deleteResult;
    }

    @Override
    public DocValuesUpdateResult docValuesUpdate(DocValuesUpdate docValuesUpdate) throws IOException {
        // Not append-only: this changes an existing document, so resolve versions under safe access, as delete and index do.
        versionMap.enforceSafeAccess();
        assert assertIncomingSequenceNumber(docValuesUpdate.origin(), docValuesUpdate.seqNo());
        // The update advances the document's seq_no and primary term through the companion columns; its version is left unchanged (the live
        // document still represents the original index operation for recovery, which keeps _seq_no and _version at the base).
        final boolean seqNoAware = engineConfig.getIndexSettings().seqNoAwareDocValuesUpdates();
        DocValuesUpdateResult result;
        int reservedDocs = 0;
        try (var ignored = acquireEnsureOpenRef(); Releasable ignored2 = versionMap.acquireLock(docValuesUpdate.uid())) {
            lastWriteNanos = docValuesUpdate.startTime();
            final DocValuesUpdateStrategy strategy = docValuesUpdateStrategyForOperation(docValuesUpdate);
            reservedDocs = strategy.reservedDocs();
            final DocValuesUpdate op = strategy.op();
            if (strategy.earlyResult() != null) {
                // A primary conflict or a CCR follower skip: nothing to apply. The result carries UNASSIGNED_SEQ_NO, so nothing is
                // replicated or marked, as for a skipped index or delete.
                result = strategy.earlyResult();
            } else {
                final DocValuesUpdatePlan plan = strategy.plan();
                assert op.seqNo() >= 0 : "ops should have an assigned seq no.; origin: " + op.origin();
                result = updateDocValuesInLucene(op, plan);
                if (seqNoAware && plan.applyInPlace() && result.getResultType() == Result.Type.SUCCESS) {
                    // Publish the new identity so optimistic-concurrency reads and realtime get see the update before the next refresh.
                    // The null location routes realtime get through the searcher, where the updated doc-values live. Flagged as a
                    // doc-values update so it is not mistaken for a newly indexed generation (see latestIndexedSeqNo).
                    versionMap.maybePutIndexUnderLock(
                        op.uid(),
                        new IndexVersionValue(null, op.version(), op.seqNo(), op.primaryTerm(), true)
                    );
                }
            }
            if (op.origin().isFromTranslog() == false && result.getResultType() == Result.Type.SUCCESS) {
                final Translog.Location location = translog.add(
                    new Translog.DocValuesUpdate(
                        op.uid(),
                        op.seqNo(),
                        op.primaryTerm(),
                        op.version(),
                        op.getIfSeqNo(),
                        op.getIfPrimaryTerm(),
                        op.updates()
                    )
                );
                result.setTranslogLocation(location);
            }
            localCheckpointTracker.markSeqNoAsProcessed(result.getSeqNo());
            if (result.getTranslogLocation() == null) {
                assert op.origin().isFromTranslog() || result.getSeqNo() == UNASSIGNED_SEQ_NO;
                localCheckpointTracker.markSeqNoAsPersisted(result.getSeqNo());
            }
            result.setTook(System.nanoTime() - op.startTime());
            result.freeze();
        } catch (RuntimeException | IOException e) {
            try {
                maybeFailEngine("doc_values_update", e);
            } catch (Exception inner) {
                e.addSuppressed(inner);
            }
            throw e;
        } finally {
            releaseInFlightDocs(reservedDocs);
        }
        return result;
    }

    /**
     * How a {@link DocValuesUpdate} is realized: the operation to apply, how it touches Lucene, and an optional early result that
     * short-circuits application (a primary conflict, or a CCR follower skip).
     */
    public record DocValuesUpdateStrategy(
        DocValuesUpdate op,
        @Nullable DocValuesUpdatePlan plan,
        @Nullable DocValuesUpdateResult earlyResult,
        int reservedDocs
    ) {}

    /**
     * Builds the {@link DocValuesUpdateStrategy} for an operation: on the primary it runs the optimistic-concurrency check, assigns a
     * sequence number, and plans an in-place apply; a replica or recovery operation is resolved against the live document. Overridden by
     * the CCR following engine, which treats a leader-assigned primary-origin operation as a replayed, non-primary operation.
     */
    protected DocValuesUpdateStrategy docValuesUpdateStrategyForOperation(DocValuesUpdate op) throws IOException {
        if (op.origin() == Operation.Origin.PRIMARY) {
            // Conflict if a racing delete or reindex changed the document since the update was prepared, as index and delete do.
            final DocValuesUpdateResult conflict = checkDocValuesUpdateConflict(op);
            if (conflict != null) {
                return new DocValuesUpdateStrategy(op, null, conflict, 0);
            }
            // The history document counts toward the shard's hard document limit, so reserve its slot before assigning a sequence number,
            // as index and delete do. On a full shard this rejects the update as a document-level failure instead of failing after the
            // sequence number is issued (which, lacking a reservation, would fail the whole engine).
            final Exception reserveError = tryAcquireInFlightDocs(op, 1);
            if (reserveError != null) {
                final DocValuesUpdateResult tooManyDocs = new DocValuesUpdateResult(
                    reserveError,
                    op.version(),
                    op.primaryTerm(),
                    SequenceNumbers.UNASSIGNED_SEQ_NO,
                    op.id()
                );
                return new DocValuesUpdateStrategy(op, null, tooManyDocs, 0);
            }
            final DocValuesUpdate seqNoOp = new DocValuesUpdate(
                op.id(),
                op.uid(),
                generateSeqNoForOperationOnPrimary(op),
                op.primaryTerm(),
                op.version(),
                op.versionType(),
                op.origin(),
                op.startTime(),
                op.updates(),
                op.getIfSeqNo(),
                op.getIfPrimaryTerm()
            );
            advanceMaxSeqNoOfUpdatesOnPrimary(seqNoOp.seqNo());
            // The primary computed this against the current live document, so it is always the document's newest operation.
            return new DocValuesUpdateStrategy(seqNoOp, DocValuesUpdatePlan.APPLY_IN_PLACE, null, 1);
        }
        advanceMaxSeqNo(op.seqNo());
        return new DocValuesUpdateStrategy(op, planDocValuesUpdateAsNonPrimary(op), null, 0);
    }

    /**
     * How an in-place doc-values update touches Lucene.
     */
    public enum DocValuesUpdatePlan {
        /** Patch the live document's columns and record the operation in history. */
        APPLY_IN_PLACE(true, true),
        /** A newer operation already changed the document: record history for recovery and CCR, but do not patch the live document. */
        HISTORY_ONLY(false, true),
        /** The operation is already in Lucene (e.g. replayed during recovery): touch nothing. */
        SKIP_LUCENE(false, false);

        private final boolean applyInPlace;
        private final boolean addHistory;

        DocValuesUpdatePlan(boolean applyInPlace, boolean addHistory) {
            this.applyInPlace = applyInPlace;
            this.addHistory = addHistory;
        }

        boolean applyInPlace() {
            return applyInPlace;
        }

        boolean addHistory() {
            return addHistory;
        }
    }

    /**
     * Resolves an in-place update against the live document's effective identity, returning a conflict result when the document no
     * longer carries the sequence number the update was prepared against (it was deleted, reindexed, or updated in between), or
     * {@code null} when the update may proceed. The companion columns are folded into the effective identity by {@link #resolveDocVersion},
     * so a prior in-place update is seen too.
     */
    private DocValuesUpdateResult checkDocValuesUpdateConflict(DocValuesUpdate op) throws IOException {
        if (op.getIfSeqNo() == SequenceNumbers.UNASSIGNED_SEQ_NO) {
            return null;
        }
        final VersionValue versionValue = resolveDocVersion(op, true);
        if (versionValue == null || versionValue.isDelete()) {
            return docValuesUpdateConflict(op, SequenceNumbers.UNASSIGNED_SEQ_NO, SequenceNumbers.UNASSIGNED_PRIMARY_TERM);
        }
        if (versionValue.seqNo != op.getIfSeqNo() || versionValue.term != op.getIfPrimaryTerm()) {
            return docValuesUpdateConflict(op, versionValue.seqNo, versionValue.term);
        }
        return null;
    }

    private DocValuesUpdateResult docValuesUpdateConflict(DocValuesUpdate op, long currentSeqNo, long currentTerm) {
        final VersionConflictEngineException e = new VersionConflictEngineException(
            shardId,
            op.id(),
            op.getIfSeqNo(),
            op.getIfPrimaryTerm(),
            currentSeqNo,
            currentTerm
        );
        return new DocValuesUpdateResult(e, op.version(), op.primaryTerm(), SequenceNumbers.UNASSIGNED_SEQ_NO, op.id());
    }

    /**
     * Plans how a replicated in-place update (replica, recovery, or CCR follower) touches Lucene. The delta is only valid against the
     * base version it was computed against (see {@link DocValuesUpdate#getIfSeqNo()}), so it is applied in place only while the live
     * document still carries that version; if a newer operation superseded it the delta is obsolete and recorded as history only, and if
     * the base has not arrived yet the operation is failed for retry.
     */
    protected DocValuesUpdatePlan planDocValuesUpdateAsNonPrimary(DocValuesUpdate op) throws IOException {
        if (hasBeenProcessedBefore(op)) {
            // Already in the Lucene commit (recovery replay or CCR redelivery): skip so it is not applied twice, and so a document
            // removed by an out-of-order delete that is not replayed is not resurrected.
            return DocValuesUpdatePlan.SKIP_LUCENE;
        }
        final long baseSeqNo = op.getIfSeqNo();
        if (baseSeqNo == SequenceNumbers.UNASSIGNED_SEQ_NO) {
            // No base identity (a sequence-number-disabled index does not replicate deltas): fall back to the seq_no comparison.
            return planDocValuesUpdateBySeqNo(op);
        }
        if (localCheckpointTracker.hasProcessed(baseSeqNo) == false) {
            // The base has not been applied on this copy yet (peer recovery and CCR deliver operations concurrently, so a delta can race
            // ahead of its base): fail the operation so it is retried once the base arrives in order. The primary gates a delta on the base
            // being at or below every tracked copy's checkpoint (see UpdateHelper), but a copy can start being tracked between that check
            // and replication (peer recovery begins tracking under an ordinary permit, and the replication group is read only after the
            // operation is applied), so a delta can still reach a copy that has not received the base. The real fix is a replica-side
            // wait-for-base, left as a follow-up.
            throw new DocValuesUpdateBaseNotPresentException(shardId, op.id(), op.seqNo(), baseSeqNo);
        }
        versionMap.enforceSafeAccess();
        final VersionValue live = resolveDocVersion(op, true);
        if (live != null && live.isDelete() == false && live.seqNo == baseSeqNo) {
            // Live document is still the base: safe to patch in place.
            return DocValuesUpdatePlan.APPLY_IN_PLACE;
        }
        // A newer reindex or delete superseded the base: the delta is obsolete. Record history for recovery and CCR, do not patch.
        return DocValuesUpdatePlan.HISTORY_ONLY;
    }

    private DocValuesUpdatePlan planDocValuesUpdateBySeqNo(DocValuesUpdate op) throws IOException {
        return switch (compareOpToLuceneDocBasedOnSeqNo(op)) {
            case OP_NEWER -> DocValuesUpdatePlan.APPLY_IN_PLACE;
            case OP_STALE_OR_EQUAL -> DocValuesUpdatePlan.HISTORY_ONLY;
            case LUCENE_DOC_NOT_FOUND -> {
                assert false : "in-place doc-values update [" + op.id() + "] seq#[" + op.seqNo() + "] found no live document";
                yield DocValuesUpdatePlan.HISTORY_ONLY;
            }
        };
    }

    private DocValuesUpdateResult updateDocValuesInLucene(DocValuesUpdate op, DocValuesUpdatePlan plan) throws IOException {
        try {
            if (plan.applyInPlace()) {
                assert assertMaxSeqNoOfUpdatesIsAdvanced(op.uid(), op.seqNo(), false, false);
                final Term uidTerm = new Term(IdFieldMapper.NAME, op.uid());
                final boolean seqNoAware = engineConfig.getIndexSettings().seqNoAwareDocValuesUpdates();
                final List<Field> fields = new ArrayList<>(op.updates().size() + 2);
                for (Translog.DocValuesUpdate.FieldUpdate update : op.updates()) {
                    fields.add(switch (update) {
                        case Translog.DocValuesUpdate.NumericFieldUpdate n -> new SortedNumericDocValuesField(n.field(), n.value());
                        case Translog.DocValuesUpdate.BinaryFieldUpdate b -> new BinaryDocValuesField(b.field(), b.value());
                    });
                }
                if (seqNoAware) {
                    // _seq_no cannot be rewritten in place, so record this update's seq_no and primary term in the companion columns;
                    // readers combine them with _seq_no as the effective identity.
                    fields.add(new NumericDocValuesField(SeqNoFieldMapper.DV_UPDATE_SEQ_NO_NAME, op.seqNo()));
                    fields.add(new NumericDocValuesField(SeqNoFieldMapper.DV_UPDATE_PRIMARY_TERM_NAME, op.primaryTerm()));
                }
                // Capture the pre-image of each field updated here for the first time, in the same updateDocValues call so a reader cannot
                // see the new value without it. Synthetic and columnar_stored sources both rebuild a past operation's _source from the live
                // columns - directly, or by overlaying them on the stored blob - so both need the pre-image; a stored source keeps its own.
                final var mappingLookup = engineConfig.getMapperService().mappingLookup();
                if (mappingLookup.isSourceSynthetic() || mappingLookup.isSourceColumnarStored()) {
                    capturePreImage(op, fields);
                }
                indexWriter.updateDocValues(uidTerm, fields.toArray(Field[]::new));
            }

            if (plan.addHistory()) {
                // Write the born-soft-deleted history document after the in-place patch. Recovery marks a committed history document's
                // seq_no as processed, so it is the operation's durability witness; writing it last means a flush between the two Lucene
                // operations can persist the patch without the witness but never the reverse, and recovery replays that gap as
                // HISTORY_ONLY. The history document carries no _id, so an updateDocValues by the _id term never rewrites it.
                final ParsedDocument history = ParsedDocument.docValuesUpdateHistory(
                    engineConfig.getIndexSettings().seqNoIndexOptions(),
                    op.id(),
                    Translog.DocValuesUpdate.serializeUpdates(op.uid(), op.getIfSeqNo(), op.getIfPrimaryTerm(), op.updates()).toBytesRef()
                );
                history.updateSeqID(op.seqNo(), op.primaryTerm());
                history.version().setLongValue(op.version());
                final LuceneDocument doc = history.docs().getFirst();
                doc.add(softDeletesField);
                indexWriter.addDocument(doc);
            }
            return new DocValuesUpdateResult(op.version(), op.primaryTerm(), op.seqNo(), op.id(), plan.applyInPlace());
        } catch (final Exception ex) {
            // A document-level failure here is unexpected (e.g. the field is not a doc-values-only field, or a corrupt index). A sequence
            // number has already been issued, so this is fatal: fail the engine, mirroring deleteInLucene.
            if (ex instanceof AlreadyClosedException == false && indexWriter.getTragicException() == null) {
                failEngine("doc values update id[" + op.id() + "] origin[" + op.origin() + "] seq#[" + op.seqNo() + "] failed", ex);
            }
            throw ex;
        }
    }

    /**
     * Appends the pre-image companion columns for every field this update touches for the first time on the live document. The field's
     * current value is read from the internal reader - the same snapshot that decides whether a pre-image already exists - so a value is
     * captured only while the live document still holds the original, and a field already captured by an earlier update is left untouched.
     * <p>
     * A document indexed but not yet refreshed is not visible to the reader; as realtime get does, the internal searcher is refreshed and
     * the read retried, which is amortized since one refresh makes every buffered document visible at once.
     */
    private void capturePreImage(DocValuesUpdate op, List<Field> fields) throws IOException {
        // The pre-image must come from the generation the update patches, and that generation must be visible to the reader before the
        // update so the patch does not also reach a reindexed-away generation held in another segment. The version map carries the latest
        // indexed generation even before a refresh makes it visible, so a reader still showing an older one is refreshed and retried. The
        // check is on the sequence number, not the version: external_gte lets a reindex keep the replaced generation's version, so two
        // generations can share a version but never a sequence number.
        final long latestIndexedSeqNo = latestIndexedSeqNo(op.uid());
        boolean refreshed = false;
        while (true) {
            final boolean captured = performActionWithDirectoryReader(SearcherScope.INTERNAL, directoryReader -> {
                final DocIdAndVersion live = VersionsAndSeqNoResolver.loadDocIdAndVersion(directoryReader, op.uid(), true);
                if (live == null || live.seqNo < latestIndexedSeqNo) {
                    return Boolean.FALSE;
                }
                readPreImage(op, live.reader, live.docId, fields);
                return Boolean.TRUE;
            });
            if (captured) {
                return;
            }
            if (refreshed) {
                // The document was planned for in-place update, so it must exist; failing here is safer than writing the new value with no
                // pre-image, which would let the recovery source reconstruct a past operation with the updated value.
                throw new IllegalStateException(
                    "in-place doc-values update [" + op.id() + "] found no live document to capture a pre-image from"
                );
            }
            refreshInternalSearcher(REAL_TIME_GET_REFRESH_SOURCE, true);
            refreshed = true;
        }
    }

    /**
     * The sequence number of the latest indexed generation of this id held in the version map, which a refresh may not have made visible to
     * the reader yet, or {@link SequenceNumbers#UNASSIGNED_SEQ_NO} when the version map holds no indexed generation (the reader already
     * reflects it). A reader showing a generation with a lower sequence number is still behind a pending reindex.
     * <p>
     * An in-place doc-values update entry is ignored: it patches the existing generation rather than creating a new one, so a reader that
     * trails it is not behind a reindex and a pre-image capture must not force a refresh on its account.
     */
    private long latestIndexedSeqNo(BytesRef uid) {
        return versionMap.getUnderLock(uid) instanceof IndexVersionValue indexed && indexed.isDocValuesUpdate() == false
            ? indexed.seqNo
            : SequenceNumbers.UNASSIGNED_SEQ_NO;
    }

    private static void readPreImage(DocValuesUpdate op, LeafReader reader, int docId, List<Field> fields) throws IOException {
        for (Translog.DocValuesUpdate.FieldUpdate update : op.updates()) {
            final String field = update.field();
            final NumericDocValues presence = reader.getNumericDocValues(DocValuesUpdatePreImage.presenceField(field));
            if (presence != null && presence.advanceExact(docId)) {
                // An earlier update already captured this field's pre-image: the original value must not be overwritten.
                continue;
            }
            // The marker is set whether or not a value is captured below, so a captured-but-absent field is not mistaken for one that was
            // never updated.
            fields.add(new NumericDocValuesField(DocValuesUpdatePreImage.presenceField(field), 1L));
            final String valueField = DocValuesUpdatePreImage.valueField(field);
            switch (update) {
                case Translog.DocValuesUpdate.NumericFieldUpdate n -> {
                    final SortedNumericDocValues dv = reader.getSortedNumericDocValues(field);
                    if (dv != null && dv.advanceExact(docId)) {
                        for (int v = 0; v < dv.docValueCount(); v++) {
                            fields.add(new SortedNumericDocValuesField(valueField, dv.nextValue()));
                        }
                    }
                }
                case Translog.DocValuesUpdate.BinaryFieldUpdate b -> {
                    final BinaryDocValues dv = reader.getBinaryDocValues(field);
                    if (dv != null && dv.advanceExact(docId)) {
                        fields.add(new BinaryDocValuesField(valueField, BytesRef.deepCopyOf(dv.binaryValue())));
                    }
                }
            }
        }
    }

    private Exception tryAcquireInFlightDocs(Operation operation, int addingDocs) {
        assert operation.origin() == Operation.Origin.PRIMARY : operation;
        assert operation.seqNo() == UNASSIGNED_SEQ_NO : operation;
        assert addingDocs > 0 : addingDocs;
        final long totalDocs = indexWriter.getPendingNumDocs() + inFlightDocCount.addAndGet(addingDocs);
        if (totalDocs > maxDocs) {
            releaseInFlightDocs(addingDocs);
            return new IllegalArgumentException(
                Strings.format(
                    TOO_MANY_DOCS_MESSAGE_PREFIX + "%d]; for more information, see [%s]",
                    maxDocs,
                    ReferenceDocs.LUCENE_MAX_DOCS_LIMIT
                )
            );
        } else {
            return null;
        }
    }

    /**
     * The shard-full failure is a plain {@link IllegalArgumentException} so clients keep the same status and error type,
     * which means it can only be recognised by its message.
     */
    public static boolean isTooManyDocsFailure(Throwable failure) {
        return failure instanceof IllegalArgumentException
            && failure.getMessage() != null
            && failure.getMessage().startsWith(TOO_MANY_DOCS_MESSAGE_PREFIX);
    }

    /**
     * Lucene rejects a term over {@code IndexWriter.MAX_TERM_LENGTH} with a plain {@link IllegalArgumentException}, so it can only
     * be recognised by its message. The client caused it, as it sent a value that cannot be indexed.
     */
    public static boolean isImmenseTermFailure(Throwable failure) {
        return failure instanceof IllegalArgumentException
            && failure.getMessage() != null
            && failure.getMessage().startsWith(IMMENSE_TERM_MESSAGE_PREFIX);
    }

    private void releaseInFlightDocs(int numDocs) {
        assert numDocs >= 0 : numDocs;
        final long newValue = inFlightDocCount.addAndGet(-numDocs);
        assert newValue >= 0 : "inFlightDocCount must not be negative [" + newValue + "]";
    }

    long getInFlightDocCount() {
        return inFlightDocCount.get();
    }

    protected DeletionStrategy deletionStrategyForOperation(final Delete delete) throws IOException {
        if (delete.origin() == Operation.Origin.PRIMARY) {
            return planDeletionAsPrimary(delete);
        } else {
            // non-primary mode (i.e., replica or recovery)
            return planDeletionAsNonPrimary(delete);
        }
    }

    protected final DeletionStrategy planDeletionAsNonPrimary(Delete delete) throws IOException {
        assert assertNonPrimaryOrigin(delete);
        final DeletionStrategy plan;
        if (hasBeenProcessedBefore(delete)) {
            // the operation seq# was processed thus this operation was already put into lucene
            // this can happen during recovery where older operations are sent from the translog that are already
            // part of the lucene commit (either from a peer recovery or a local translog)
            // or due to concurrent indexing & recovery. For the former it is important to skip lucene as the operation in
            // question may have been deleted in an out of order op that is not replayed.
            // See testRecoverFromStoreWithOutOfOrderDelete for an example of local recovery
            // See testRecoveryWithOutOfOrderDelete for an example of peer recovery
            plan = DeletionStrategy.processButSkipLucene(false, delete.version());
        } else {
            final OpVsLuceneDocStatus opVsLucene = compareOpToLuceneDocBasedOnSeqNo(delete);
            if (opVsLucene == OpVsLuceneDocStatus.OP_STALE_OR_EQUAL) {
                plan = DeletionStrategy.processAsStaleOp(delete.version());
            } else {
                plan = DeletionStrategy.processNormally(opVsLucene == OpVsLuceneDocStatus.LUCENE_DOC_NOT_FOUND, delete.version(), 0);
            }
        }
        return plan;
    }

    protected boolean assertNonPrimaryOrigin(final Operation operation) {
        assert operation.origin() != Operation.Origin.PRIMARY : "planing as primary but got " + operation.origin();
        return true;
    }

    private DeletionStrategy planDeletionAsPrimary(Delete delete) throws IOException {
        assert delete.origin() == Operation.Origin.PRIMARY : "planing as primary but got " + delete.origin();
        if (sequenceNumbersAreDisabled()
            && delete.getIfSeqNo() != UNASSIGNED_SEQ_NO
            && delete.getIfPrimaryTerm() != UNASSIGNED_PRIMARY_TERM) {
            return DeletionStrategy.optimisticConcurrencyControlNotSupported(delete.id(), shardId);
        }

        // resolve operation from external to internal
        final VersionValue versionValue = resolveDocVersion(delete, delete.getIfSeqNo() != UNASSIGNED_SEQ_NO);
        assert incrementVersionLookup();
        final long currentVersion = versionValue == null ? Versions.NOT_FOUND : versionValue.version;
        final boolean currentlyDeleted = versionValue == null || versionValue.isDelete();

        final DeletionStrategy plan;
        if (delete.getIfSeqNo() != UNASSIGNED_SEQ_NO && currentlyDeleted) {
            final VersionConflictEngineException e = new VersionConflictEngineException(
                shardId,
                delete.id(),
                delete.getIfSeqNo(),
                delete.getIfPrimaryTerm(),
                UNASSIGNED_SEQ_NO,
                UNASSIGNED_PRIMARY_TERM
            );
            plan = DeletionStrategy.skipDueToVersionConflict(e, currentVersion, true, delete.id());
        } else if (delete.getIfSeqNo() != UNASSIGNED_SEQ_NO
            && (versionValue.seqNo != delete.getIfSeqNo() || versionValue.term != delete.getIfPrimaryTerm())) {
                final VersionConflictEngineException e = new VersionConflictEngineException(
                    shardId,
                    delete.id(),
                    delete.getIfSeqNo(),
                    delete.getIfPrimaryTerm(),
                    versionValue.seqNo,
                    versionValue.term
                );
                plan = DeletionStrategy.skipDueToVersionConflict(e, currentVersion, currentlyDeleted, delete.id());
            } else if (delete.versionType().isVersionConflictForWrites(currentVersion, delete.version(), currentlyDeleted)) {
                final VersionConflictEngineException e = new VersionConflictEngineException(
                    shardId,
                    "[" + delete.id() + "]",
                    delete.versionType().explainConflictForWrites(currentVersion, delete.version(), true)
                );
                plan = DeletionStrategy.skipDueToVersionConflict(e, currentVersion, currentlyDeleted, delete.id());
            } else {
                final Exception reserveError = tryAcquireInFlightDocs(delete, 1);
                if (reserveError != null) {
                    plan = DeletionStrategy.failAsTooManyDocs(reserveError, delete.id());
                } else {
                    final long versionOfDeletion = delete.versionType().updateVersion(currentVersion, delete.version());
                    plan = DeletionStrategy.processNormally(currentlyDeleted, versionOfDeletion, 1);
                }
            }
        return plan;
    }

    /// Executes a delete operation in Lucene by writing a tombstone document.
    ///
    /// Rather than hard-deleting the document, a tombstone is written using
    /// [soft-update semantics][IndexWriter#softUpdateDocument]: the tombstone carries the
    /// [Lucene#SOFT_DELETES_FIELD] marker so that Lucene's [org.apache.lucene.index.SoftDeletesRetentionMergePolicy]
    /// can retain it during merges (used for peer-recovery and CCR).
    ///
    /// When the document is already deleted or this is a stale replay, the tombstone is written with
    /// [IndexWriter#addDocument] (new document). Otherwise [IndexWriter#softUpdateDocument] is used
    /// (new generation of the same document).
    private DeleteResult deleteInLucene(Delete delete, DeletionStrategy plan) throws IOException {
        assert assertMaxSeqNoOfUpdatesIsAdvanced(delete.uid(), delete.seqNo(), false, false);
        try {
            final ParsedDocument tombstone = ParsedDocument.deleteTombstone(
                engineConfig.getIndexSettings().seqNoIndexOptions(),
                engineConfig.getIndexSettings().useDocValuesSkipper(),
                useTsdbSyntheticId,
                engineConfig.getMapperService().isUseColumnarId(),
                delete.id(),
                delete.uid()
            );
            assert tombstone.docs().size() == 1 : "Tombstone doc should have single doc [" + tombstone + "]";
            tombstone.updateSeqID(delete.seqNo(), delete.primaryTerm());
            tombstone.version().setLongValue(plan.versionOfDeletion);
            final LuceneDocument doc = tombstone.docs().getFirst();
            assert doc.getField(SeqNoFieldMapper.TOMBSTONE_NAME) != null
                : "Delete tombstone document but _tombstone field is not set [" + doc + " ]";
            doc.add(softDeletesField);
            logDocumentsDetails(List.of(doc), delete.id(), delete.uid());
            if (plan.addStaleOpToLucene || plan.currentlyDeleted) {
                indexWriter.addDocument(doc);
            } else {
                indexWriter.softUpdateDocument(new Term(IdFieldMapper.NAME, delete.uid()), doc, softDeletesField);
            }
            return new DeleteResult(
                plan.versionOfDeletion,
                delete.primaryTerm(),
                delete.seqNo(),
                plan.currentlyDeleted == false,
                delete.id()
            );
        } catch (final Exception ex) {
            /*
             * Document level failures when deleting are unexpected, we likely hit something fatal such as the Lucene index being corrupt,
             * or the Lucene document limit. We have already issued a sequence number here so this is fatal, fail the engine.
             */
            if (ex instanceof AlreadyClosedException == false && indexWriter.getTragicException() == null) {
                final String reason = String.format(
                    Locale.ROOT,
                    "delete id[%s] origin [%s] seq#[%d] failed at the document level",
                    delete.id(),
                    delete.origin(),
                    delete.seqNo()
                );
                failEngine(reason, ex);
            }
            throw ex;
        }
    }

    protected static final class DeletionStrategy {
        // of a rare double delete
        final boolean deleteFromLucene;
        final boolean addStaleOpToLucene;
        final boolean currentlyDeleted;
        final long versionOfDeletion;
        final Optional<DeleteResult> earlyResultOnPreflightError;
        final int reservedDocs;

        private DeletionStrategy(
            boolean deleteFromLucene,
            boolean addStaleOpToLucene,
            boolean currentlyDeleted,
            long versionOfDeletion,
            int reservedDocs,
            DeleteResult earlyResultOnPreflightError
        ) {
            assert (deleteFromLucene && earlyResultOnPreflightError != null) == false
                : Strings.format(
                    "can only delete from lucene or have a preflight result but not both."
                        + " deleteFromLucene: %s, earlyResultOnPreflightError: %s",
                    deleteFromLucene,
                    earlyResultOnPreflightError
                );
            this.deleteFromLucene = deleteFromLucene;
            this.addStaleOpToLucene = addStaleOpToLucene;
            this.currentlyDeleted = currentlyDeleted;
            this.versionOfDeletion = versionOfDeletion;
            this.reservedDocs = reservedDocs;
            assert reservedDocs == 0 || deleteFromLucene || addStaleOpToLucene : reservedDocs;
            this.earlyResultOnPreflightError = earlyResultOnPreflightError == null
                ? Optional.empty()
                : Optional.of(earlyResultOnPreflightError);
        }

        public static DeletionStrategy skipDueToVersionConflict(
            VersionConflictEngineException e,
            long currentVersion,
            boolean currentlyDeleted,
            String id
        ) {
            final DeleteResult deleteResult = new DeleteResult(
                e,
                currentVersion,
                UNASSIGNED_PRIMARY_TERM,
                UNASSIGNED_SEQ_NO,
                currentlyDeleted == false,
                id
            );
            return new DeletionStrategy(false, false, currentlyDeleted, Versions.NOT_FOUND, 0, deleteResult);
        }

        static DeletionStrategy processNormally(boolean currentlyDeleted, long versionOfDeletion, int reservedDocs) {
            return new DeletionStrategy(true, false, currentlyDeleted, versionOfDeletion, reservedDocs, null);

        }

        public static DeletionStrategy processButSkipLucene(boolean currentlyDeleted, long versionOfDeletion) {
            return new DeletionStrategy(false, false, currentlyDeleted, versionOfDeletion, 0, null);
        }

        static DeletionStrategy processAsStaleOp(long versionOfDeletion) {
            return new DeletionStrategy(false, true, false, versionOfDeletion, 0, null);
        }

        static DeletionStrategy failAsTooManyDocs(Exception e, String id) {
            final DeleteResult deleteResult = new DeleteResult(
                e,
                Versions.NOT_FOUND,
                UNASSIGNED_PRIMARY_TERM,
                UNASSIGNED_SEQ_NO,
                false,
                id
            );
            return new DeletionStrategy(false, false, false, Versions.NOT_FOUND, 0, deleteResult);
        }

        static DeletionStrategy optimisticConcurrencyControlNotSupported(String id, ShardId shardId) {
            final DeleteResult deleteResult = new DeleteResult(
                new OCCNotSupportedException(shardId),
                Versions.NOT_FOUND,
                UNASSIGNED_PRIMARY_TERM,
                UNASSIGNED_SEQ_NO,
                false,
                id
            );
            return new DeletionStrategy(false, false, false, Versions.NOT_FOUND, 0, deleteResult);
        }
    }

    @Override
    public void maybePruneDeletes() {
        // It's expensive to prune because we walk the deletes map acquiring dirtyLock for each uid so we only do it
        // every 1/4 of gcDeletesInMillis:
        if (engineConfig.isEnableGcDeletes()
            && engineConfig.getThreadPool().relativeTimeInMillis() - lastDeleteVersionPruneTimeMSec > getGcDeletesInMillis() * 0.25) {
            pruneDeletedTombstones();
        }
    }

    @Override
    public NoOpResult noOp(final NoOp noOp) throws IOException {
        final NoOpResult noOpResult;
        try (var ignored = acquireEnsureOpenRef()) {
            noOpResult = innerNoOp(noOp);
        } catch (final Exception e) {
            try {
                maybeFailEngine("noop", e);
            } catch (Exception inner) {
                e.addSuppressed(inner);
            }
            throw e;
        }
        return noOpResult;
    }

    private NoOpResult innerNoOp(final NoOp noOp) throws IOException {
        assert isDrainedForClose() == false;
        assert noOp.seqNo() > SequenceNumbers.NO_OPS_PERFORMED;
        final long seqNo = noOp.seqNo();
        try (Releasable ignored = noOpKeyedLock.acquire(seqNo)) {
            final NoOpResult noOpResult = applyNoOpToLucene(noOp);
            if (noOp.origin().isFromTranslog() == false && noOpResult.getResultType() == Result.Type.SUCCESS) {
                final Translog.Location location = translog.add(new Translog.NoOp(noOp.seqNo(), noOp.primaryTerm(), noOp.reason()));
                noOpResult.setTranslogLocation(location);
            }
            localCheckpointTracker.markSeqNoAsProcessed(noOpResult.getSeqNo());
            if (noOpResult.getTranslogLocation() == null) {
                // the op is coming from the translog (and is hence persisted already) or it does not have a sequence number
                assert noOp.origin().isFromTranslog() || noOpResult.getSeqNo() == UNASSIGNED_SEQ_NO;
                localCheckpointTracker.markSeqNoAsPersisted(noOpResult.getSeqNo());
            }
            noOpResult.setTook(System.nanoTime() - noOp.startTime());
            noOpResult.freeze();
            return noOpResult;
        } finally {
            assert isDrainedForClose() == false;
        }
    }

    /**
     * Applies a no-op to Lucene only: runs the pre-flight check, marks the seqNo as seen, and (unless the op was
     * already processed) writes the tombstone document. It does <em>not</em> touch the translog or the checkpoint
     * tracker — those are the caller's responsibility. The batch indexing path uses this so the no-op's translog
     * entry can be folded into a single {@link IndexOperationBatch.TranslogRecord}
     * <p>
     * The caller must hold the {@link #noOpKeyedLock} for {@code noOp.seqNo()}.
     */
    private NoOpResult applyNoOpToLucene(final NoOp noOp) throws IOException {
        assert noOpKeyedLock.isHeldByCurrentThread(noOp.seqNo());
        final Optional<Exception> preFlightError = preFlightCheckForNoOp(noOp);
        if (preFlightError.isPresent()) {
            return new NoOpResult(UNASSIGNED_PRIMARY_TERM, UNASSIGNED_SEQ_NO, preFlightError.get());
        }
        advanceMaxSeqNo(noOp.seqNo());
        if (hasBeenProcessedBefore(noOp) == false) {
            try {
                final ParsedDocument tombstone = ParsedDocument.noopTombstone(
                    engineConfig.getIndexSettings().seqNoIndexOptions(),
                    noOp.reason()
                );
                tombstone.updateSeqID(noOp.seqNo(), noOp.primaryTerm());
                // A noop tombstone does not require a _version but it's added to have a fully dense docvalues for the version
                // field. 1L is selected to optimize the compression because it might probably be the most common value in
                // version field.
                tombstone.version().setLongValue(1L);
                assert tombstone.docs().size() == 1 : "Tombstone should have a single doc [" + tombstone + "]";
                final LuceneDocument doc = tombstone.docs().getFirst();
                assert doc.getField(SeqNoFieldMapper.TOMBSTONE_NAME) != null
                    : "Noop tombstone document but _tombstone field is not set [" + doc + " ]";
                doc.add(softDeletesField);
                indexWriter.addDocument(doc);
            } catch (final Exception ex) {
                /*
                 * Document level failures when adding a no-op are unexpected, we likely hit something fatal such as the Lucene
                 * index being corrupt, or the Lucene document limit. We have already issued a sequence number here so this is
                 * fatal, fail the engine.
                 */
                if (ex instanceof AlreadyClosedException == false && indexWriter.getTragicException() == null) {
                    failEngine("no-op origin[" + noOp.origin() + "] seq#[" + noOp.seqNo() + "] failed at document level", ex);
                }
                throw ex;
            }
        }
        return new NoOpResult(noOp.primaryTerm(), noOp.seqNo());
    }

    /**
     * Executes a pre-flight check for a given NoOp.
     * If this method returns a non-empty result, the engine won't process this NoOp and returns a failure.
     */
    protected Optional<Exception> preFlightCheckForNoOp(final NoOp noOp) throws IOException {
        return Optional.empty();
    }

    @Override
    public RefreshResult refresh(String source) throws EngineException {
        return refresh(source, SearcherScope.EXTERNAL, true);
    }

    @Override
    public void maybeRefresh(String source, ActionListener<RefreshResult> listener) throws EngineException {
        ActionListener.completeWith(listener, () -> refresh(source, SearcherScope.EXTERNAL, false));
    }

    protected RefreshResult refreshInternalSearcher(String source, boolean block) throws EngineException {
        return refresh(source, SearcherScope.INTERNAL, block);
    }

    protected final RefreshResult refresh(String source, SearcherScope scope, boolean block) throws EngineException {
        // both refresh types will result in an internal refresh but only the external will also
        // pass the new reader reference to the external reader manager.
        final long localCheckpointBeforeRefresh = localCheckpointTracker.getProcessedCheckpoint();
        boolean refreshed = false;
        long segmentGeneration = RefreshResult.UNKNOWN_GENERATION;
        try {
            // refresh does not need to hold readLock as ReferenceManager can handle correctly if the engine is closed in mid-way.
            if (store.tryIncRef()) {
                // increment the ref just to ensure nobody closes the store during a refresh
                try {
                    // even though we maintain 2 managers we really do the heavy-lifting only once.
                    // the second refresh will only do the extra work we have to do for warming caches etc.
                    ReferenceManager<ElasticsearchDirectoryReader> referenceManager = getReferenceManager(scope);
                    long generationBeforeRefresh = lastCommittedSegmentInfos.getGeneration();

                    // The shard uses a reentrant read/write lock to guard again engine changes, a type of lock that prioritizes the threads
                    // waiting for the write lock over the threads trying to acquire a (non-reentrant) read lock. Because refresh listeners
                    // sometimes access the engine read lock, we need to ensure that they won't block if another thread is waiting for the
                    // engine write lock, so we acquire the read lock upfront before the refresh lock.
                    final var engineReadLock = engineConfig.getEngineResetLock().readLock();

                    // it is intentional that we never refresh both internal / external together
                    if (block) {
                        engineReadLock.lock();
                        try {
                            referenceManager.maybeRefreshBlocking();
                            segmentGeneration = segmentGenerationAfterRefresh(referenceManager, generationBeforeRefresh);
                            refreshed = true;
                        } finally {
                            engineReadLock.unlock();
                        }
                    } else {
                        if (engineReadLock.tryLock()) {
                            try {
                                refreshed = referenceManager.maybeRefresh();
                                if (refreshed) {
                                    segmentGeneration = segmentGenerationAfterRefresh(referenceManager, generationBeforeRefresh);
                                }
                            } finally {
                                engineReadLock.unlock();
                            }
                        }
                    }
                } finally {
                    store.decRef();
                }
                if (refreshed) {
                    lastRefreshedCheckpointListener.updateRefreshedCheckpoint(localCheckpointBeforeRefresh);
                }
            } else {
                refreshed = false;
            }
        } catch (AlreadyClosedException e) {
            failOnTragicEvent(e);
            throw e;
        } catch (Exception e) {
            try {
                failEngine("refresh failed source[" + source + "]", e);
            } catch (Exception inner) {
                e.addSuppressed(inner);
            }
            throw new RefreshFailedEngineException(shardId, e);
        }
        assert refreshed == false || lastRefreshedCheckpoint() >= localCheckpointBeforeRefresh
            : "refresh checkpoint was not advanced; "
                + "local_checkpoint="
                + localCheckpointBeforeRefresh
                + " refresh_checkpoint="
                + lastRefreshedCheckpoint();
        // TODO: maybe we should just put a scheduled job in threadPool?
        // We check for pruning in each delete request, but we also prune here e.g. in case a delete burst comes in and then no more deletes
        // for a long time:
        maybePruneDeletes();
        mergeScheduler.refreshConfig();
        long primaryTerm = config().getPrimaryTermSupplier().getAsLong();
        return new RefreshResult(refreshed, primaryTerm, segmentGeneration);
    }

    private long segmentGenerationAfterRefresh(
        ReferenceManager<ElasticsearchDirectoryReader> referenceManager,
        long generationBeforeRefresh
    ) throws IOException {
        assert store.hasReferences();
        assert engineConfig.getEngineResetLock().isReadLockedByCurrentThread() : "prevent concurrent engine resets";
        final ElasticsearchDirectoryReader current = referenceManager.acquire();
        try {
            // Just use the generation from the reader when https://github.com/apache/lucene/pull/12177 is included.
            return Math.max(current.getIndexCommit().getGeneration(), generationBeforeRefresh);
        } finally {
            referenceManager.release(current);
        }
    }

    @Override
    public void writeIndexingBuffer() throws IOException {
        final long reclaimableVersionMapBytes = versionMap.reclaimableRefreshRamBytes();
        // Only count bytes that are not already being written to disk. Note: this number may be negative at times if these two metrics get
        // updated concurrently. It's fine as it's only being used as a heuristic to decide on a full refresh vs. writing a single segment.
        // TODO: it might be more relevant to use the RAM usage of the largest DWPT as opposed to the overall RAM usage? Can we get this
        // exposed in Lucene?
        final long indexWriterBytesUsed = indexWriter.ramBytesUsed() - indexWriter.getFlushingBytes();

        if (reclaimableVersionMapBytes >= indexWriterBytesUsed) {
            // This method expects to reclaim memory quickly, so if the version map is using more memory than the IndexWriter buffer then we
            // do a refresh, which is the only way to reclaim memory from the version map. IndexWriter#flushNextBuffer has similar logic: if
            // pending deletes occupy more than half of RAMBufferSizeMB then deletes are applied too.
            reclaimVersionMapMemory();
        } else {
            // Write the largest pending segment.
            indexWriter.flushNextBuffer();
        }
    }

    protected void reclaimVersionMapMemory() {
        // If we're already halfway through the flush thresholds, then we do a flush. This will save us from writing segments twice
        // independently in a short period of time, once to reclaim version map memory and then to reclaim the translog. For
        // memory-constrained deployments that need to refresh often to reclaim memory, this may require flushing 2x more often than
        // expected, but the general assumption is that this downside is an ok trade-off given the benefit of flushing the whole content of
        // the indexing buffer less often.
        final long flushThresholdSizeInBytes = Math.max(
            Translog.DEFAULT_HEADER_SIZE_IN_BYTES + 1,
            config().getIndexSettings().getFlushThresholdSize(totalDiskSpace).getBytes() / 2
        );
        final long flushThresholdAgeInNanos = config().getIndexSettings().getFlushThresholdAge().getNanos() / 2;
        if (shouldPeriodicallyFlush(flushThresholdSizeInBytes, flushThresholdAgeInNanos)) {
            flush(false, false, ActionListener.noop());
        } else {
            refresh("write indexing buffer", SearcherScope.INTERNAL, false);
        }
    }

    @Override
    public boolean shouldPeriodicallyFlush() {
        final long flushThresholdSizeInBytes = config().getIndexSettings().getFlushThresholdSize(totalDiskSpace).getBytes();
        final long flushThresholdAgeInNanos = config().getIndexSettings().getFlushThresholdAge().getNanos();
        return shouldPeriodicallyFlush(flushThresholdSizeInBytes, flushThresholdAgeInNanos);
    }

    private boolean shouldPeriodicallyFlush(long flushThresholdSizeInBytes, long flushThresholdAgeInNanos) {
        ensureOpen();
        if (shouldPeriodicallyFlushAfterBigMerge.get()) {
            return true;
        }
        final long localCheckpointOfLastCommit = Long.parseLong(
            lastCommittedSegmentInfos.userData.get(SequenceNumbers.LOCAL_CHECKPOINT_KEY)
        );
        final long translogGenerationOfLastCommit = translog.getMinGenerationForSeqNo(localCheckpointOfLastCommit + 1)
            .translogFileGeneration();
        if (translog.sizeInBytesByMinGen(translogGenerationOfLastCommit) < flushThresholdSizeInBytes
            && relativeTimeInNanosSupplier.getAsLong() - lastFlushTimestamp < flushThresholdAgeInNanos) {
            return false;
        }
        /*
         * We flush to reduce the size of uncommitted translog but strictly speaking the uncommitted size won't always be
         * below the flush-threshold after a flush. To avoid getting into an endless loop of flushing, we only enable the
         * periodically flush condition if this condition is disabled after a flush. The condition will change if the new
         * commit points to the later generation the last commit's(eg. gen-of-last-commit < gen-of-new-commit)[1].
         *
         * When the local checkpoint equals to max_seqno, and translog-gen of the last commit equals to translog-gen of
         * the new commit, we know that the last generation must contain operations because its size is above the flush
         * threshold and the flush-threshold is guaranteed to be higher than an empty translog by the setting validation.
         * This guarantees that the new commit will point to the newly rolled generation. In fact, this scenario only
         * happens when the generation-threshold is close to or above the flush-threshold; otherwise we have rolled
         * generations as the generation-threshold was reached, then the first condition (eg. [1]) is already satisfied.
         *
         * This method is to maintain translog only, thus IndexWriter#hasUncommittedChanges condition is not considered.
         */
        final long translogGenerationOfNewCommit = translog.getMinGenerationForSeqNo(localCheckpointTracker.getProcessedCheckpoint() + 1)
            .translogFileGeneration();
        return translogGenerationOfLastCommit < translogGenerationOfNewCommit
            || localCheckpointTracker.getProcessedCheckpoint() == localCheckpointTracker.getMaxSeqNo();
    }

    @Override
    protected void flushHoldingLock(boolean force, boolean waitIfOngoing, FlushResultListener listener) throws EngineException {
        ensureOpen(); // best-effort, a concurrent failEngine() can still happen but that's ok
        if (force && waitIfOngoing == false) {
            final String message = "wait_if_ongoing must be true for a force flush: force=" + force + " wait_if_ongoing=" + waitIfOngoing;
            assert false : message;
            throw new IllegalArgumentException(message);
        }
        final long generation;

        // Acquire an engine read lock before the flush lock. If we were not acquiring a read lock here, a concurrent engine reset could
        // hold the engine write lock and later be blocked waiting for the flush lock (still holding the write lock), while the current
        // thread could be blocked waiting for the write lock to be released (and therefore never release the flush lock).
        final var engineReadLock = engineConfig.getEngineResetLock().readLock();
        engineReadLock.lock();
        try {
            if (flushLock.tryLock() == false) {
                // if we can't get the lock right away we block if needed otherwise barf
                if (waitIfOngoing == false) {
                    logger.trace("detected an in-flight flush, not blocking to wait for it's completion");
                    listener.onResponse(FlushResult.FLUSH_REQUEST_SKIPPED_DUE_TO_COLLISION);
                    return;
                }
                logger.trace("waiting for in-flight flush to finish");
                flushLock.lock();
                logger.trace("acquired flush lock after blocking");
            } else {
                logger.trace("acquired flush lock immediately");
            }

            final long startTime = System.nanoTime();
            try {
                // Only flush if (1) Lucene has uncommitted docs, or (2) forced by caller, or (3) the
                // newly created commit points to a different translog generation (can free translog),
                // or (4) the local checkpoint information in the last commit is stale, which slows down future recoveries.
                boolean hasUncommittedChanges = hasUncommittedChanges();
                if (hasUncommittedChanges
                    || force
                    || shouldPeriodicallyFlush()
                    || getProcessedLocalCheckpoint() > Long.parseLong(
                        lastCommittedSegmentInfos.userData.get(SequenceNumbers.LOCAL_CHECKPOINT_KEY)
                    )) {
                    ensureCanFlush();
                    Translog.Location commitLocation = getTranslogLastWriteLocation();
                    try {
                        translog.rollGeneration();
                        logger.trace("starting commit for flush; commitTranslog=true");
                        long lastFlushTimestamp = relativeTimeInNanosSupplier.getAsLong();
                        // Pre-emptively recording the upcoming segment generation so that the live version map archive records
                        // the correct segment generation for doc IDs that go to the archive while a flush is happening. Otherwise,
                        // if right after committing the IndexWriter new docs get indexed/updated and a refresh moves them to the archive,
                        // we clear them from the archive once we see that segment generation on the search shards, but those changes
                        // were not included in the commit since they happened right after it.
                        preCommitSegmentGeneration.set(lastCommittedSegmentInfos.getGeneration() + 1);
                        commitIndexWriter(indexWriter, translog);
                        logger.trace("finished commit for flush");
                        // we need to refresh in order to clear older version values
                        refresh("version_table_flush", SearcherScope.INTERNAL, true);
                        translog.trimUnreferencedReaders();
                        // Update the translog location for flushListener if (1) the writeLocation has changed during the flush and
                        // (2) indexWriter has committed all the changes (checks must be done in this order).
                        // If the indexWriter has uncommitted changes, they will be flushed by the next flush as intended.
                        final Translog.Location writeLocationAfterFlush = translog.getLastWriteLocation();
                        if (writeLocationAfterFlush.equals(commitLocation) == false && hasUncommittedChanges() == false) {
                            assert writeLocationAfterFlush.compareTo(commitLocation) > 0
                                : writeLocationAfterFlush + " <= " + commitLocation;
                            commitLocation = writeLocationAfterFlush;
                        }
                        // Use the timestamp from when the flush started, but only update it in case of success, so that any exception in
                        // the above lines would not lead the engine to think that it recently flushed, when it did not.
                        this.lastFlushTimestamp = lastFlushTimestamp;
                    } catch (AlreadyClosedException e) {
                        failOnTragicEvent(e);
                        throw e;
                    } catch (Exception e) {
                        throw new FlushFailedEngineException(shardId, e);
                    }
                    refreshLastCommittedSegmentInfos();
                    generation = lastCommittedSegmentInfos.getGeneration();
                    flushListener.afterFlush(generation, commitLocation);
                } else {
                    generation = lastCommittedSegmentInfos.getGeneration();
                }
                listener.afterFlushWithLock(generation);
            } catch (FlushFailedEngineException ex) {
                maybeFailEngine("flush", ex);
                reportFlushFailure(ex);
                listener.onFailure(ex);
                return;
            } catch (Exception e) {
                reportFlushFailure(e);
                listener.onFailure(e);
                return;
            } finally {
                totalFlushTimeExcludingWaitingOnLock.inc(System.nanoTime() - startTime);
                flushLock.unlock();
                logger.trace("released flush lock");
            }
        } finally {
            engineReadLock.unlock();
        }

        afterFlush(generation);

        // We don't have to do this here; we do it defensively to make sure that even if wall clock time is misbehaving
        // (e.g., moves backwards) we will at least still sometimes prune deleted tombstones:
        if (engineConfig.isEnableGcDeletes()) {
            pruneDeletedTombstones();
        }

        waitForCommitDurability(generation, listener.map(v -> new FlushResult(false, generation)));
    }

    protected final boolean isFlushLockIsHeldByCurrentThread() {
        return flushLock.isHeldByCurrentThread();
    }

    protected boolean hasUncommittedChanges() {
        return indexWriter.hasUncommittedChanges();
    }

    private void refreshLastCommittedSegmentInfos() {
        /*
         * we have to inc-ref the store here since if the engine is closed by a tragic event
         * we don't acquire the write lock and wait until we have exclusive access. This might also
         * dec the store reference which can essentially close the store and unless we can inc the reference
         * we can't use it.
         */
        store.incRef();
        try {
            // reread the last committed segment infos
            lastCommittedSegmentInfos = store.readLastCommittedSegmentsInfo();
        } catch (Exception e) {
            if (isClosed.get() == false) {
                logger.warn("failed to read latest segment infos on flush", e);
                if (Lucene.isCorruptionException(e)) {
                    throw new FlushFailedEngineException(shardId, e);
                }
            }
        } finally {
            store.decRef();
        }
    }

    protected void afterFlush(long generation) {}

    @Override
    public void rollTranslogGeneration() throws EngineException {
        try (var ignored = acquireEnsureOpenRef()) {
            translog.rollGeneration();
            translog.trimUnreferencedReaders();
        } catch (AlreadyClosedException e) {
            failOnTragicEvent(e);
            throw e;
        } catch (Exception e) {
            try {
                failEngine("translog trimming failed", e);
            } catch (Exception inner) {
                e.addSuppressed(inner);
            }
            throw new EngineException(shardId, "failed to roll translog", e);
        }
    }

    @Override
    public void trimUnreferencedTranslogFiles() throws EngineException {
        try (var ignored = acquireEnsureOpenRef()) {
            translog.trimUnreferencedReaders();
        } catch (AlreadyClosedException e) {
            failOnTragicEvent(e);
            throw e;
        } catch (Exception e) {
            try {
                failEngine("translog trimming failed", e);
            } catch (Exception inner) {
                e.addSuppressed(inner);
            }
            throw new EngineException(shardId, "failed to trim translog", e);
        }
    }

    @Override
    public boolean shouldRollTranslogGeneration() {
        return getTranslog().shouldRollGeneration();
    }

    @Override
    public void trimOperationsFromTranslog(long belowTerm, long aboveSeqNo) throws EngineException {
        try (var ignored = acquireEnsureOpenRef()) {
            translog.trimOperations(belowTerm, aboveSeqNo);
        } catch (AlreadyClosedException e) {
            failOnTragicEvent(e);
            throw e;
        } catch (Exception e) {
            try {
                failEngine("translog operations trimming failed", e);
            } catch (Exception inner) {
                e.addSuppressed(inner);
            }
            throw new EngineException(shardId, "failed to trim translog operations", e);
        }
    }

    private void pruneDeletedTombstones() {
        /*
         * We need to deploy two different trimming strategies for GC deletes on primary and replicas. Delete operations on primary
         * are remembered for at least one GC delete cycle and trimmed periodically. This is, at the moment, the best we can do on
         * primary for user facing APIs but this arbitrary time limit is problematic for replicas. On replicas however we should
         * trim only deletes whose seqno at most the local checkpoint. This requirement is explained as follows.
         *
         * Suppose o1 and o2 are two operations on the same document with seq#(o1) < seq#(o2), and o2 arrives before o1 on the replica.
         * o2 is processed normally since it arrives first; when o1 arrives it should be discarded:
         * - If seq#(o1) <= LCP, then it will be not be added to Lucene, as it was already previously added.
         * - If seq#(o1)  > LCP, then it depends on the nature of o2:
         *   *) If o2 is a delete then its seq# is recorded in the VersionMap, since seq#(o2) > seq#(o1) > LCP,
         *      so a lookup can find it and determine that o1 is stale.
         *   *) If o2 is an indexing then its seq# is either in Lucene (if refreshed) or the VersionMap (if not refreshed yet),
         *      so a real-time lookup can find it and determine that o1 is stale.
         *
         * Here we prefer to deploy a single trimming strategy, which satisfies two constraints, on both primary and replicas because:
         * - It's simpler - no need to distinguish if an engine is running at primary mode or replica mode or being promoted.
         * - If a replica subsequently is promoted, user experience is maintained as that replica remembers deletes for the last GC cycle.
         *
         * However, the version map may consume less memory if we deploy two different trimming strategies for primary and replicas.
         */
        final long timeMSec = engineConfig.getThreadPool().relativeTimeInMillis();
        final long maxTimestampToPrune = timeMSec - engineConfig.getIndexSettings().getGcDeletesInMillis();
        versionMap.pruneTombstones(maxTimestampToPrune, localCheckpointTracker.getProcessedCheckpoint());
        lastDeleteVersionPruneTimeMSec = timeMSec;
    }

    // testing
    void clearDeletedTombstones() {
        versionMap.pruneTombstones(Long.MAX_VALUE, localCheckpointTracker.getMaxSeqNo());
    }

    // for testing
    final Map<BytesRef, VersionValue> getVersionMap() {
        return Stream.concat(versionMap.getAllCurrent().entrySet().stream(), versionMap.getAllTombstones().entrySet().stream())
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    @Override
    public void forceMerge(final boolean flush, int maxNumSegments, boolean onlyExpungeDeletes, final String forceMergeUUID)
        throws EngineException, IOException {
        if (onlyExpungeDeletes && maxNumSegments >= 0) {
            throw new IllegalArgumentException("only_expunge_deletes and max_num_segments are mutually exclusive");
        }
        /*
         * We do NOT acquire the readlock here since we are waiting on the merges to finish
         * that's fine since the IW.rollback should stop all the threads and trigger an IOException
         * causing us to fail the forceMerge
         */
        optimizeLock.lock();
        try {
            ensureOpen();
            store.incRef(); // increment the ref just to ensure nobody closes the store while we optimize
            try {
                if (onlyExpungeDeletes) {
                    indexWriter.forceMergeDeletes(true /* blocks and waits for merges*/);
                    this.forceMergeUUID = forceMergeUUID;
                } else if (maxNumSegments <= 0) {
                    indexWriter.maybeMerge();
                } else {
                    indexWriter.forceMerge(maxNumSegments, true /* blocks and waits for merges*/);
                    this.forceMergeUUID = forceMergeUUID;
                }
                if (flush) {
                    // TODO: Migrate to using async apic
                    flush(false, true);

                    // If any merges happened then we need to release the unmerged input segments so they can be deleted. A periodic refresh
                    // will do this eventually unless the user has disabled refreshes or isn't searching this shard frequently, in which
                    // case we should do something here to ensure a timely refresh occurs. However there's no real need to defer it nor to
                    // have any should-we-actually-refresh-here logic: we're already doing an expensive force-merge operation at the user's
                    // request and therefore don't expect any further writes so we may as well do the final refresh immediately and get it
                    // out of the way.
                    refresh("force-merge");
                }
            } finally {
                store.decRef();
            }
        } catch (AlreadyClosedException ex) {
            /* in this case we first check if the engine is still open. If so this exception is just fine
             * and expected. We don't hold any locks while we block on forceMerge otherwise it would block
             * closing the engine as well. If we are not closed we pass it on to failOnTragicEvent which ensures
             * we are handling a tragic even exception here */
            ensureOpen(ex);
            failOnTragicEvent(ex);
            throw ex;
        } catch (Exception e) {
            try {
                maybeFailEngine("force merge", e);
            } catch (Exception inner) {
                e.addSuppressed(inner);
            }
            throw e;
        } finally {
            optimizeLock.unlock();
        }
    }

    private IndexCommitRef acquireIndexCommitRef(final Supplier<IndexCommit> indexCommitSupplier) {
        store.incRef();
        boolean success = false;
        try {
            final IndexCommit indexCommit = indexCommitSupplier.get();
            final IndexCommitRef commitRef = new IndexCommitRef(
                indexCommit,
                () -> IOUtils.close(() -> releaseIndexCommit(indexCommit), store::decRef)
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
    public IndexCommitRef acquireLastIndexCommit(final boolean flushFirst) throws EngineException {
        // we have to flush outside of the readlock otherwise we might have a problem upgrading
        // the to a write lock when we fail the engine in this operation
        if (flushFirst) {
            logger.trace("start flush for snapshot");
            final AtomicReference<IndexCommitRef> acquiredCommit = new AtomicReference<>();
            // TODO: Split acquireLastIndexCommit into two apis one with blocking flushes one without
            PlainActionFuture<FlushResult> future = new PlainActionFuture<>();
            try {
                flush(false, true, FlushResultListener.wrap(future, generation -> {
                    acquiredCommit.set(acquireIndexCommitRef(() -> indexDeletionPolicy.acquireIndexCommit(false)));
                    assert acquiredCommit.get().getIndexCommit().getGeneration() == generation
                        : "acquired commit generation ["
                            + acquiredCommit.get().getIndexCommit().getGeneration()
                            + "] does not match flush generation ["
                            + generation
                            + "]";
                }));
                future.actionGet();
            } catch (Exception e) {
                IOUtils.closeWhileHandlingException(acquiredCommit.getAndSet(null));
                throw e;
            }
            logger.trace("finish flush for snapshot");
            final IndexCommitRef commitRef = acquiredCommit.get();
            assert commitRef != null : "flush succeeded but commit was not acquired";
            return commitRef;
        }
        return acquireIndexCommitRef(() -> indexDeletionPolicy.acquireIndexCommit(false));
    }

    @Override
    public IndexCommitRef acquireSafeIndexCommit() throws EngineException {
        return acquireIndexCommitRef(() -> indexDeletionPolicy.acquireIndexCommit(true));
    }

    private void releaseIndexCommit(IndexCommit snapshot) throws IOException {
        // Revisit the deletion policy if we can clean up the snapshotting commit.
        if (indexDeletionPolicy.releaseIndexCommit(snapshot)) {
            try {
                // Here we don't have to trim translog because snapshotting an index commit
                // does not lock translog or prevents unreferenced files from trimming.
                indexWriter.deleteUnusedFiles();
            } catch (AlreadyClosedException ignored) {
                // That's ok, we'll clean up unused files the next time it's opened.
            }
        }
    }

    @Override
    public SafeCommitInfo getSafeCommitInfo() {
        return indexDeletionPolicy.getSafeCommitInfo();
    }

    private boolean failOnTragicEvent(AlreadyClosedException ex) {
        final boolean engineFailed;
        // if we are already closed due to some tragic exception
        // we need to fail the engine. it might have already been failed before
        // but we are double-checking it's failed and closed
        if (indexWriter.isOpen() == false && indexWriter.getTragicException() != null) {
            final Exception tragicException;
            if (indexWriter.getTragicException() instanceof Exception) {
                tragicException = (Exception) indexWriter.getTragicException();
            } else {
                tragicException = new RuntimeException(indexWriter.getTragicException());
            }
            failEngine("already closed by tragic event on the index writer", tragicException);
            engineFailed = true;
        } else if (translog.isOpen() == false && translog.getTragicException() != null) {
            failEngine("already closed by tragic event on the translog", translog.getTragicException());
            engineFailed = true;
        } else if (failedEngine.get() == null && isClosing() == false && isClosed.get() == false) {
            // we are closed but the engine is not failed yet?
            // this smells like a bug - we only expect ACE if we are in a fatal case i.e. either translog or IW is closed by
            // a tragic event or has closed itself. if that is not the case we are in a buggy state and raise an assertion error
            throw new AssertionError("Unexpected AlreadyClosedException", ex);
        } else {
            engineFailed = false;
        }
        return engineFailed;
    }

    @Override
    protected boolean maybeFailEngine(String source, Exception e) {
        boolean shouldFail = super.maybeFailEngine(source, e);
        if (shouldFail) {
            return true;
        }
        // Check for AlreadyClosedException -- ACE is a very special
        // exception that should only be thrown in a tragic event. we pass on the checks to failOnTragicEvent which will
        // throw and AssertionError if the tragic event condition is not met.
        if (e instanceof AlreadyClosedException) {
            return failOnTragicEvent((AlreadyClosedException) e);
        } else if (e != null
            && ((indexWriter.isOpen() == false && indexWriter.getTragicException() == e)
                || (translog.isOpen() == false && translog.getTragicException() == e))) {
                    // this spot on - we are handling the tragic event exception here so we have to fail the engine
                    // right away
                    failEngine(source, e);
                    return true;
                }
        return false;
    }

    @Override
    public SegmentInfos getLastCommittedSegmentInfos() {
        return lastCommittedSegmentInfos;
    }

    @Override
    protected final void writerSegmentStats(SegmentsStats stats) {
        stats.addVersionMapMemoryInBytes(versionMap.ramBytesUsed());
        stats.addIndexWriterMemoryInBytes(indexWriter.ramBytesUsed());
        stats.updateMaxUnsafeAutoIdTimestamp(maxUnsafeAutoIdTimestamp.get());
    }

    @Override
    public long getIndexBufferRAMBytesUsed() {
        // We don't guard w/ readLock here, so we could throw AlreadyClosedException
        return indexWriter.ramBytesUsed() + versionMap.ramBytesUsedForRefresh();
    }

    @Override
    public List<Segment> segments() {
        return segments(false, false);
    }

    @Override
    public List<Segment> segments(boolean includeVectorFormatsInfo, boolean includeAutoCalibration) {
        try (var ignored = acquireEnsureOpenRef()) {
            Segment[] segmentsArr = getSegmentInfo(lastCommittedSegmentInfos, includeVectorFormatsInfo, includeAutoCalibration);

            // fill in the merges flag
            Set<OnGoingMerge> onGoingMerges = mergeScheduler.onGoingMerges();
            for (OnGoingMerge onGoingMerge : onGoingMerges) {
                for (SegmentCommitInfo segmentInfoPerCommit : onGoingMerge.getMergedSegments()) {
                    for (Segment segment : segmentsArr) {
                        if (segment.getName().equals(segmentInfoPerCommit.info.name)) {
                            segment.mergeId = onGoingMerge.getId();
                            break;
                        }
                    }
                }
            }
            return Arrays.asList(segmentsArr);
        }
    }

    @Override
    protected final void closeNoLock(String reason, CountDownLatch closedLatch) {
        if (isClosed.compareAndSet(false, true)) {
            assert isDrainedForClose() || failEngineLock.isHeldByCurrentThread()
                : "Either all operations must have been drained or the engine must be currently be failing itself";
            try {
                this.versionMap.clear();
                if (internalReaderManager != null) {
                    internalReaderManager.removeListener(versionMap);
                }
                try {
                    IOUtils.close(flushListener, externalReaderManager, internalReaderManager);
                } catch (Exception e) {
                    logger.warn("Failed to close ReaderManager", e);
                }
                try {
                    IOUtils.close(translog);
                } catch (Exception e) {
                    logger.warn("Failed to close translog", e);
                }
                // no need to commit in this case!, we snapshot before we close the shard, so translog and all sync'ed
                logger.trace("rollback indexWriter");
                try {
                    assert ClusterApplierService.assertNotApplyingClusterState();
                    indexWriter.rollback();
                } catch (AlreadyClosedException ex) {
                    failOnTragicEvent(ex);
                    throw ex;
                }
                logger.trace("rollback indexWriter done");
            } catch (Exception e) {
                logger.warn("failed to rollback writer on close", e);
            } finally {
                try {
                    store.decRef();
                    logger.debug("engine closed [{}]", reason);
                } finally {
                    closedLatch.countDown();
                }
            }
        }
    }

    @Override
    protected final ReferenceManager<ElasticsearchDirectoryReader> getReferenceManager(SearcherScope scope) {
        return switch (scope) {
            case INTERNAL -> internalReaderManager;
            case EXTERNAL -> externalReaderManager;
        };
    }

    private IndexWriter createWriter() throws IOException {
        try {
            final IndexWriterConfig iwc = getIndexWriterConfig();
            return createWriter(store.directory(), iwc);
        } catch (LockObtainFailedException ex) {
            logger.warn("could not lock IndexWriter", ex);
            throw ex;
        }
    }

    // protected for testing
    protected IndexWriter createWriter(Directory directory, IndexWriterConfig iwc) throws IOException {
        return new ElasticsearchIndexWriter(directory, iwc, logger);
    }

    // with tests.verbose, lucene sets this up: plumb to align with filesystem stream
    private static final boolean TESTS_VERBOSE = Booleans.parseBoolean(System.getProperty("tests.verbose", "false"));

    private static final boolean SHUFFLE_FORCE_MERGE = Booleans.parseBoolean(
        System.getProperty("es.shuffle_forced_merge", Boolean.TRUE.toString())
    );

    private IndexWriterConfig getIndexWriterConfig() {
        final IndexWriterConfig iwc = new IndexWriterConfig(engineConfig.getAnalyzer());
        iwc.setCommitOnClose(false); // we by default don't commit on close
        iwc.setOpenMode(IndexWriterConfig.OpenMode.APPEND);
        iwc.setIndexDeletionPolicy(indexDeletionPolicy);
        iwc.setInfoStream(TESTS_VERBOSE ? InfoStream.getDefault() : new LoggerInfoStream(logger));
        iwc.setMergeScheduler(mergeScheduler.getMergeScheduler());
        // Give us the opportunity to upgrade old segments while performing
        // background merges
        MergePolicy mergePolicy = config().getMergePolicy();
        // always configure soft-deletes field so an engine with soft-deletes disabled can open a Lucene index with soft-deletes.
        iwc.setSoftDeletesField(Lucene.SOFT_DELETES_FIELD);
        final var seqNoIndexOptions = engineConfig.getIndexSettings().seqNoIndexOptions();
        // sequence numbers are trimmed when doc values only are used
        final boolean pruneSeqNo = engineConfig.getIndexSettings().sequenceNumbersDisabled()
            && seqNoIndexOptions == SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY;
        mergePolicy = new PruningMergePolicy(
            engineConfig.getIndexSettings().isRecoverySourceSyntheticEnabled() ? null : SourceFieldMapper.RECOVERY_SOURCE_NAME,
            engineConfig.getIndexSettings().isRecoverySourceSyntheticEnabled()
                ? SourceFieldMapper.RECOVERY_SOURCE_SIZE_NAME
                : SourceFieldMapper.RECOVERY_SOURCE_NAME,
            engineConfig.getIndexSettings().getMode().isTsdb(),
            pruneSeqNo,
            () -> softDeletesPolicy.getRetentionQuery(seqNoIndexOptions),
            new SoftDeletesRetentionMergePolicy(
                Lucene.SOFT_DELETES_FIELD,
                () -> softDeletesPolicy.getRetentionQuery(seqNoIndexOptions),
                useTsdbSyntheticId ? mergePolicy : new PrunePostingsMergePolicy(mergePolicy, IdFieldMapper.NAME)
            ),
            engineConfig.getIndexSettings().useTimeSeriesSyntheticId()
        );
        if (SHUFFLE_FORCE_MERGE) {
            // We wrap the merge policy for all indices even though it is mostly useful for time-based indices
            // but there should be no overhead for other type of indices so it's simpler than adding a setting
            // to enable it.
            mergePolicy = new ShuffleForcedMergePolicy(mergePolicy);
        }
        iwc.setMergePolicy(wrapMergePolicy(mergePolicy));
        if (engineConfig.getIndexSettings().getMode().isStrictColumnar()) {
            // Sparse doc-values overlays keep an in-place update to the changed documents instead of rewriting the whole column. Only
            // columnar indices update doc values in place; elsewhere the overlay stays off so the write path is unchanged. The overlay
            // belongs to the updatable doc-values feature, so with the flag off it stays off (0) here too, leaving a columnar index's
            // write path unchanged until the feature ships (this matches index.doc_values.max_overlays only being registered then).
            final int maxDocValuesOverlays = FieldMapper.DOC_VALUES_UPDATABLE_FEATURE_FLAG.isEnabled()
                ? engineConfig.getIndexSettings().getDocValuesMaxOverlays()
                : 0;
            iwc.setMaxDocValuesOverlays(maxDocValuesOverlays);
        }
        // TODO: Introduce an index setting for setMaxFullFlushMergeWaitMillis
        iwc.setMaxFullFlushMergeWaitMillis(-1);
        iwc.setSimilarity(engineConfig.getSimilarity());
        iwc.setRAMBufferSizeMB(engineConfig.getIndexingBufferSize().getMbFrac());
        final IndexWriter.IndexReaderWarmer mergedSegmentWarmer = engineConfig.getMergedSegmentWarmer();
        if (mergedSegmentWarmer != null) {
            // Lucene silently skips the merged segment warmer unless reader pooling is enabled. It is on by default and also gets
            // enabled by the first DirectoryReader.open(writer), so this is set explicitly only to keep the warmer working
            // if that default or the settings above ever change.
            iwc.setReaderPooling(true);
            iwc.setMergedSegmentWarmer(mergedSegmentWarmer);
        }

        Codec codec = engineConfig.getCodec();
        if (DiscoveryNode.isStateless(engineConfig.getIndexSettings().getNodeSettings())) {
            codec = new TrackingPostingsInMemoryBytesCodec(codec);
        }
        iwc.setCodec(codec);

        boolean useCompoundFile = engineConfig.getUseCompoundFile();
        iwc.setUseCompoundFile(useCompoundFile);
        if (useCompoundFile == false) {
            logger.warn(
                "[{}] is set to false, this should only be used in tests and can cause serious problems in production environments",
                EngineConfig.USE_COMPOUND_FILE
            );
        }
        if (config().getIndexSort() != null) {
            iwc.setIndexSort(config().getIndexSort());
            if (config().getIndexSettings().getIndexVersionCreated().onOrAfter(IndexVersions.INDEX_SORTING_ON_NESTED)) {
                // Needed to support index sorting in the presence of nested objects.
                iwc.setParentField(ROOT_DOC_FIELD_NAME);
            }
        }
        // Provide a custom leaf sorter, so that index readers opened from this writer
        // will have its leaves sorted according the given leaf sorter.
        if (engineConfig.getLeafSorter() != null) {
            iwc.setLeafSorter(engineConfig.getLeafSorter());
        }
        return iwc;
    }

    /**
     * Allows subclasses to wrap the {@link MergePolicy} before it is installed on the writer. It is applied last, so the
     * returned policy is the outermost one and the {@code OneMerge}s it produces are the instances the {@link IndexWriter}
     * actually executes. The default implementation wraps merges in a {@link SizeTrackingOneMerge}; overrides should do the same
     * (e.g. by extending it) so that the merged segment size is recorded for merge metrics.
     */
    protected MergePolicy wrapMergePolicy(MergePolicy mergePolicy) {
        return new OneMergeWrappingMergePolicy(mergePolicy, SizeTrackingOneMerge::new);
    }

    /** A listener that warms the segments if needed when acquiring a new reader */
    static final class RefreshWarmerListener implements BiConsumer<ElasticsearchDirectoryReader, ElasticsearchDirectoryReader> {
        private final Warmer warmer;
        private final Logger logger;
        private final AtomicBoolean isEngineClosed;

        RefreshWarmerListener(Logger logger, AtomicBoolean isEngineClosed, EngineConfig engineConfig) {
            warmer = engineConfig.getWarmer();
            this.logger = logger;
            this.isEngineClosed = isEngineClosed;
        }

        @Override
        public void accept(ElasticsearchDirectoryReader reader, ElasticsearchDirectoryReader previousReader) {
            if (warmer != null) {
                try {
                    warmer.warm(reader);
                } catch (Exception e) {
                    if (isEngineClosed.get() == false) {
                        logger.warn("failed to prepare/warm", e);
                    }
                }
            }
        }
    }

    @Override
    public void activateThrottling() {
        // Synchronize on throttleRequestCount to make activateThrottling and deactivateThrottling
        // atomic w.r.t each other
        synchronized (throttleRequestCount) {
            int count = throttleRequestCount.incrementAndGet();
            assert count >= 1 : "invalid post-increment throttleRequestCount=" + count;
            if (count == 1) {
                throttle.activate();
            }
        }
    }

    @Override
    public void deactivateThrottling() {
        // Synchronize on throttleRequestCount to make activateThrottling and deactivateThrottling
        // atomic w.r.t each other
        synchronized (throttleRequestCount) {
            int count = throttleRequestCount.decrementAndGet();
            assert count >= 0 : "invalid post-decrement throttleRequestCount=" + count;
            if (count == 0) {
                throttle.deactivate();
            }
        }
    }

    @Override
    public void suspendThrottling() {
        throttle.suspendThrottle();
    }

    @Override
    public void resumeThrottling() {
        throttle.resumeThrottle();
    }

    @Override
    public boolean isThrottled() {
        return throttle.isThrottled();
    }

    boolean throttleLockIsHeldByCurrentThread() {  // to be used in assertions and tests only
        return throttle.throttleLockIsHeldByCurrentThread();
    }

    @Override
    public long getIndexThrottleTimeInMillis() {
        return throttle.getThrottleTimeInMillis();
    }

    long getGcDeletesInMillis() {
        return engineConfig.getIndexSettings().getGcDeletesInMillis();
    }

    LiveIndexWriterConfig getCurrentIndexWriterConfig() {
        return indexWriter.getConfig();
    }

    protected void maybeFlushAfterMerge(OnGoingMerge merge) {
        if (indexWriter.getTragicException() == null
            && indexWriter.hasPendingMerges() == false
            && System.nanoTime() - lastWriteNanos >= engineConfig.getFlushMergesAfter().nanos()) {
            // NEVER do this on a merge thread since we acquire some locks blocking here and if we concurrently rollback the
            // writer
            // we deadlock on engine#close for instance.
            engineConfig.getThreadPool().executor(ThreadPool.Names.FLUSH).execute(new AbstractRunnable() {
                @Override
                public void onFailure(Exception e) {
                    if (isClosed.get() == false) {
                        logger.warn("failed to flush after merge has finished", e);
                    } else {
                        logger.info("failed to flush after merge has finished during shard close");
                    }
                }

                @Override
                protected void doRun() {
                    // if we have no pending merges and we are supposed to flush once merges have finished to
                    // free up transient disk usage of the (presumably biggish) segments that were just merged
                    flush();
                }
            });
        } else if (merge.getTotalBytesSize() >= engineConfig.getIndexSettings().getFlushAfterMergeThresholdSize().getBytes()) {
            // we hit a significant merge which would allow us to free up memory if we'd commit it hence on the next change
            // we should execute a flush on the next operation if that's a flush after inactive or indexing a document.
            // we could fork a thread and do it right away but we try to minimize forking and piggyback on outside events.
            shouldPeriodicallyFlushAfterBigMerge.set(true);
        }
    }

    protected ElasticsearchMergeScheduler createMergeScheduler(
        ShardId shardId,
        IndexSettings indexSettings,
        @Nullable ThreadPoolMergeExecutorService threadPoolMergeExecutorService,
        MergeMetrics mergeMetrics
    ) {
        if (threadPoolMergeExecutorService != null) {
            return new EngineThreadPoolMergeScheduler(shardId, indexSettings, threadPoolMergeExecutorService, mergeMetrics);
        } else {
            return new EngineConcurrentMergeScheduler(shardId, indexSettings);
        }
    }

    // for testing
    protected ElasticsearchMergeScheduler getMergeScheduler() {
        return mergeScheduler;
    }

    private final class EngineThreadPoolMergeScheduler extends ThreadPoolMergeScheduler {
        EngineThreadPoolMergeScheduler(
            ShardId shardId,
            IndexSettings indexSettings,
            ThreadPoolMergeExecutorService threadPoolMergeExecutorService,
            MergeMetrics mergeMetrics
        ) {
            super(shardId, indexSettings, threadPoolMergeExecutorService, InternalEngine.this::estimateMergeBytes, mergeMetrics);
        }

        @Override
        protected synchronized void enableIndexingThrottling(int numRunningMerges, int numQueuedMerges, int configuredMaxMergeCount) {
            logger.info(
                "now throttling indexing: numRunningMerges={}, numQueuedMerges={}, maxNumMergesConfigured={}",
                numRunningMerges,
                numQueuedMerges,
                configuredMaxMergeCount
            );
            InternalEngine.this.activateThrottling();
        }

        @Override
        protected synchronized void disableIndexingThrottling(int numRunningMerges, int numQueuedMerges, int configuredMaxMergeCount) {
            logger.info(
                "stop throttling indexing: numRunningMerges={}, numQueuedMerges={}, maxNumMergesConfigured={}",
                numRunningMerges,
                numQueuedMerges,
                configuredMaxMergeCount
            );
            InternalEngine.this.deactivateThrottling();
        }

        @Override
        public synchronized void afterMerge(OnGoingMerge merge) {
            maybeFlushAfterMerge(merge);
        }

        @Override
        protected void handleMergeException(final Throwable exc) {
            mergeException(exc);
        }
    }

    private final class EngineConcurrentMergeScheduler extends ElasticsearchConcurrentMergeScheduler {
        private final AtomicInteger numMergesInFlight = new AtomicInteger(0);
        private final AtomicBoolean isThrottling = new AtomicBoolean();

        EngineConcurrentMergeScheduler(ShardId shardId, IndexSettings indexSettings) {
            super(shardId, indexSettings);
        }

        @Override
        public synchronized void beforeMerge(OnGoingMerge merge) {
            int maxNumMerges = getMaxMergeCount();
            if (numMergesInFlight.incrementAndGet() > maxNumMerges) {
                if (isThrottling.getAndSet(true) == false) {
                    logger.info("now throttling indexing: numMergesInFlight={}, maxNumMerges={}", numMergesInFlight, maxNumMerges);
                    activateThrottling();
                }
            }
        }

        @Override
        public synchronized void afterMerge(OnGoingMerge merge) {
            int maxNumMerges = getMaxMergeCount();
            if (numMergesInFlight.decrementAndGet() <= maxNumMerges) {
                if (isThrottling.getAndSet(false)) {
                    logger.info("stop throttling indexing: numMergesInFlight={}, maxNumMerges={}", numMergesInFlight, maxNumMerges);
                    deactivateThrottling();
                }
            }
            maybeFlushAfterMerge(merge);
        }

        @Override
        protected void handleMergeException(final Throwable exc) {
            mergeException(exc);
        }
    }

    protected void mergeException(final Throwable exc) {
        engineConfig.getThreadPool().generic().execute(new AbstractRunnable() {
            @Override
            public void onFailure(Exception e) {
                logger.debug("merge failure action rejected", e);
            }

            @Override
            protected void doRun() throws Exception {
                /*
                 * We do this on another thread rather than the merge thread that we are initially called on so that we have complete
                 * confidence that the call stack does not contain catch statements that would cause the error that might be thrown
                 * here from being caught and never reaching the uncaught exception handler.
                 */
                failEngine("merge failed", new MergePolicy.MergeException(exc));
            }
        });
    }

    /**
     * Commits the specified index writer.
     *
     * @param writer   the index writer to commit
     * @param translog the translog
     */
    protected void commitIndexWriter(final IndexWriter writer, final Translog translog) throws IOException {
        assert isFlushLockIsHeldByCurrentThread();
        ensureCanFlush();
        try {
            final long localCheckpoint = localCheckpointTracker.getProcessedCheckpoint();
            writer.setLiveCommitData(() -> {
                /*
                 * The user data captured above (e.g. local checkpoint) contains data that must be evaluated *before* Lucene flushes
                 * segments, including the local checkpoint amongst other values. The maximum sequence number is different, we never want
                 * the maximum sequence number to be less than the last sequence number to go into a Lucene commit, otherwise we run the
                 * risk of re-using a sequence number for two different documents when restoring from this commit point and subsequently
                 * writing new documents to the index. Since we only know which Lucene documents made it into the final commit after the
                 * {@link IndexWriter#commit()} call flushes all documents, we defer computation of the maximum sequence number to the time
                 * of invocation of the commit data iterator (which occurs after all documents have been flushed to Lucene).
                 */
                final Map<String, String> extraCommitUserData = getCommitExtraUserData(localCheckpoint);
                final Map<String, String> commitData = Maps.newMapWithExpectedSize(8 + extraCommitUserData.size());
                commitData.putAll(extraCommitUserData);
                commitData.put(Translog.TRANSLOG_UUID_KEY, translog.getTranslogUUID());
                commitData.put(SequenceNumbers.LOCAL_CHECKPOINT_KEY, Long.toString(localCheckpoint));
                commitData.put(SequenceNumbers.MAX_SEQ_NO, Long.toString(localCheckpointTracker.getMaxSeqNo()));
                commitData.put(MAX_UNSAFE_AUTO_ID_TIMESTAMP_COMMIT_ID, Long.toString(maxUnsafeAutoIdTimestamp.get()));
                commitData.put(HISTORY_UUID_KEY, historyUUID);
                final String currentForceMergeUUID = forceMergeUUID;
                if (currentForceMergeUUID != null) {
                    commitData.put(FORCE_MERGE_UUID_KEY, currentForceMergeUUID);
                }
                commitData.put(Engine.MIN_RETAINED_SEQNO, Long.toString(softDeletesPolicy.getMinRetainedSeqNo()));
                commitData.put(ES_VERSION, IndexVersion.current().toString());
                logger.trace("committing writer with commit data [{}]", commitData);
                return commitData.entrySet().iterator();
            });
            shouldPeriodicallyFlushAfterBigMerge.set(false);
            writer.commit();
        } catch (final Exception ex) {
            try {
                failEngine("lucene commit failed", ex);
            } catch (final Exception inner) {
                ex.addSuppressed(inner);
            }
            throw ex;
        } catch (final AssertionError e) {
            /*
             * If assertions are enabled, IndexWriter throws AssertionError on commit if any files don't exist, but tests that randomly
             * throw FileNotFoundException or NoSuchFileException can also hit this.
             */
            if (ExceptionsHelper.stackTrace(e).contains("org.apache.lucene.index.IndexWriter.filesExist")) {
                final EngineException engineException = new EngineException(shardId, "failed to commit engine", e);
                try {
                    failEngine("lucene commit failed", engineException);
                } catch (final Exception inner) {
                    engineException.addSuppressed(inner);
                }
                throw engineException;
            } else {
                throw e;
            }
        }
    }

    /**
     * Allows InternalEngine extenders to return custom key-value pairs which will be included in the Lucene commit user-data. Custom user
     * data keys can be overwritten by if their keys conflict keys used by InternalEngine.
     *
     * @param localCheckpoint the local checkpoint of the commit
     */
    protected Map<String, String> getCommitExtraUserData(final long localCheckpoint) {
        return Collections.emptyMap();
    }

    protected void ensureCanFlush() {
        // translog recovery happens after the engine is fully constructed.
        // If we are in this stage we have to prevent flushes from this
        // engine otherwise we might loose documents if the flush succeeds
        // and the translog recovery fails when we "commit" the translog on flush.
        if (pendingTranslogRecovery.get()) {
            throw new PendingTranslogRecoveryException(shardId.toString() + " flushes are disabled - pending translog recovery");
        }
    }

    @Override
    public void onSettingsChanged() {
        mergeScheduler.refreshConfig();
        // config().isEnableGcDeletes() or config.getGcDeletesInMillis() may have changed:
        maybePruneDeletes();
        softDeletesPolicy.setRetentionOperations(config().getIndexSettings().getSoftDeleteRetentionOperations());
    }

    public MergeStats getMergeStats() {
        return mergeScheduler.stats();
    }

    protected LocalCheckpointTracker getLocalCheckpointTracker() {
        return localCheckpointTracker;
    }

    @Override
    public long getLastSyncedGlobalCheckpoint() {
        return getTranslog().getLastSyncedGlobalCheckpoint();
    }

    @Override
    public long getMaxSeqNo() {
        return localCheckpointTracker.getMaxSeqNo();
    }

    @Override
    public long getProcessedLocalCheckpoint() {
        return localCheckpointTracker.getProcessedCheckpoint();
    }

    @Override
    public long getPersistedLocalCheckpoint() {
        return localCheckpointTracker.getPersistedCheckpoint();
    }

    /**
     * Advances the max_seq_no of this engine to at least the given value.
     */
    protected final void advanceMaxSeqNo(long seqNo) {
        localCheckpointTracker.advanceMaxSeqNo(seqNo);
    }

    /**
     * Checks if the given operation has been processed in this engine or not.
     * @return true if the given operation was processed; otherwise false.
     */
    protected final boolean hasBeenProcessedBefore(Operation op) {
        if (Assertions.ENABLED) {
            assert op.seqNo() != UNASSIGNED_SEQ_NO : "operation is not assigned seq_no";
            if (op.operationType() == Operation.TYPE.NO_OP) {
                assert noOpKeyedLock.isHeldByCurrentThread(op.seqNo());
            } else {
                assert versionMap.assertKeyedLockHeldByCurrentThread(op.uid());
            }
        }
        return localCheckpointTracker.hasProcessed(op.seqNo());
    }

    @Override
    public SeqNoStats getSeqNoStats(long globalCheckpoint) {
        return localCheckpointTracker.getStats(globalCheckpoint);
    }

    /**
     * Returns the number of times a version was looked up from the index.
     * Note this is only available if assertions are enabled
     */
    long getNumIndexVersionsLookups() { // for testing
        return numIndexVersionsLookups.count();
    }

    /**
     * Returns the number of times a version was looked up either from memory or from the index.
     * Note this is only available if assertions are enabled
     */
    long getNumVersionLookups() { // for testing
        return numVersionLookups.count();
    }

    private boolean incrementVersionLookup() { // only used by asserts
        numVersionLookups.inc();
        return true;
    }

    private boolean incrementIndexVersionLookup() {
        numIndexVersionsLookups.inc();
        return true;
    }

    boolean isSafeAccessRequired() {
        return versionMap.isSafeAccessRequired();
    }

    /**
     * Returns the number of documents have been deleted since this engine was opened.
     * This count does not include the deletions from the existing segments before opening engine.
     */
    long getNumDocDeletes() {
        return numDocDeletes.count();
    }

    /**
     * Returns the number of documents have been appended since this engine was opened.
     * This count does not include the appends from the existing segments before opening engine.
     */
    long getNumDocAppends() {
        return numDocAppends.count();
    }

    /**
     * Returns the number of documents have been updated since this engine was opened.
     * This count does not include the updates from the existing segments before opening engine.
     */
    long getNumDocUpdates() {
        return numDocUpdates.count();
    }

    @Override
    public long getTotalFlushTimeExcludingWaitingOnLockInMillis() {
        return TimeUnit.NANOSECONDS.toMillis(totalFlushTimeExcludingWaitingOnLock.sum());
    }

    /**
     * Counts a flush failure unless it is a pending translog recovery or an {@link AlreadyClosedException}. A flush that fails the
     * index writer or translog itself surfaces the original exception, so an {@link AlreadyClosedException} means that something else
     * closed them first: a clean close, or an engine failure that is reported where it happened.
     */
    private void reportFlushFailure(Exception e) {
        try {
            if (e instanceof AlreadyClosedException == false && e instanceof PendingTranslogRecoveryException == false) {
                engineConfig.getFlushMetrics().onFailure(engineConfig.getIndexSettings().getMode(), e);
            }
        } catch (Exception inner) {
            // must not stop the flush listener from completing
            if (inner != e) {
                inner.addSuppressed(e);
            }
            logger.warn("failed to report flush failure", inner);
        }
    }

    @Override
    public int countChanges(String source, long fromSeqNo, long toSeqNo) throws IOException {
        ensureOpen();
        refreshIfNeeded(source, toSeqNo);
        try (Searcher searcher = acquireSearcher(source, SearcherScope.INTERNAL)) {
            return LuceneChangesSnapshot.countOperations(searcher, engineConfig.getIndexSettings(), fromSeqNo, toSeqNo);
        } catch (Exception e) {
            try {
                maybeFailEngine("count changes", e);
            } catch (Exception inner) {
                e.addSuppressed(inner);
            }
            throw e;
        }
    }

    private CircuitBreaker requestBreaker() {
        final CircuitBreakerService service = engineConfig.getCircuitBreakerService();
        return service == null ? NoopCircuitBreaker.INSTANCE : service.getBreaker(CircuitBreaker.REQUEST);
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
        if (enableRecoverySource == false) {
            throw new IllegalStateException(
                "Changes snapshot are unavailable when the "
                    + RecoverySettings.INDICES_RECOVERY_SOURCE_ENABLED_SETTING.getKey()
                    + " setting is disabled."
            );
        }
        ensureOpen();
        refreshIfNeeded(source, toSeqNo);
        Searcher searcher = acquireSearcher(source, SearcherScope.INTERNAL);
        try {
            final Translog.Snapshot snapshot;
            if (engineConfig.getIndexSettings().isRecoverySourceSyntheticEnabled()) {
                snapshot = new LuceneSyntheticSourceChangesSnapshot(
                    engineConfig.getMapperService(),
                    searcher,
                    SearchBasedChangesSnapshot.DEFAULT_BATCH_SIZE,
                    maxChunkSize,
                    fromSeqNo,
                    toSeqNo,
                    requiredFullRange,
                    accessStats
                );
            } else {
                snapshot = new LuceneChangesSnapshot(
                    engineConfig.getMapperService(),
                    searcher,
                    SearchBasedChangesSnapshot.DEFAULT_BATCH_SIZE,
                    fromSeqNo,
                    toSeqNo,
                    requiredFullRange,
                    singleConsumer,
                    accessStats,
                    maxPreloadedSourceBytes,
                    requestBreaker()
                );
            }
            searcher = null;
            return snapshot;
        } catch (Exception e) {
            try {
                maybeFailEngine("acquire changes snapshot", e);
            } catch (Exception inner) {
                e.addSuppressed(inner);
            }
            throw e;
        } finally {
            IOUtils.close(searcher);
        }
    }

    @Override
    public boolean hasCompleteOperationHistory(String reason, long startingSeqNo) {
        return getMinRetainedSeqNo() <= startingSeqNo;
    }

    /**
     * Returns the minimum seqno that is retained in the Lucene index.
     * Operations whose seq# are at least this value should exist in the Lucene index.
     */
    public final long getMinRetainedSeqNo() {
        return softDeletesPolicy.getMinRetainedSeqNo();
    }

    @Override
    public Closeable acquireHistoryRetentionLock() {
        return softDeletesPolicy.acquireRetentionLock();
    }

    /**
     * Gets the commit data from {@link IndexWriter} as a map.
     */
    private static Map<String, String> commitDataAsMap(final IndexWriter indexWriter) {
        final Map<String, String> commitData = Maps.newMapWithExpectedSize(8);
        for (Map.Entry<String, String> entry : indexWriter.getLiveCommitData()) {
            commitData.put(entry.getKey(), entry.getValue());
        }
        return commitData;
    }

    private static class ElasticsearchIndexWriter extends IndexWriter {

        private final Logger logger;

        ElasticsearchIndexWriter(Directory directory, IndexWriterConfig indexWriterConfig, Logger logger) throws IOException {
            super(directory, indexWriterConfig);
            this.logger = logger;
        }

        @Override
        public void onTragicEvent(Throwable tragedy, String location) {
            assert tragedy != null;
            try {
                if (getConfig().getMergeScheduler() instanceof ThreadPoolMergeScheduler mergeScheduler) {
                    try {
                        // Must be executed before calling IndexWriter#onTragicEvent
                        mergeScheduler.onTragicEvent(tragedy);
                    } catch (Exception e) {
                        logger.warn("Exception thrown when notifying the merge scheduler of a tragic event", e);
                        if (tragedy != e) {
                            tragedy.addSuppressed(e);
                        }
                    }
                }
            } finally {
                super.onTragicEvent(tragedy, location);
            }
        }

        @Override
        public long deleteDocuments(Term... terms) throws IOException {
            if (Assertions.ENABLED) {
                throw new AssertionError("must not hard delete documents");
            }
            return super.deleteDocuments(terms);
        }

        @Override
        public long tryDeleteDocument(IndexReader readerIn, int docID) throws IOException {
            if (Assertions.ENABLED) {
                throw new AssertionError("tryDeleteDocument is not supported. See Lucene#DirectoryReaderWithAllLiveDocs");
            }
            return super.tryDeleteDocument(readerIn, docID);
        }
    }

    /**
     * Returned the last local checkpoint value has been refreshed internally.
     */
    final long lastRefreshedCheckpoint() {
        return lastRefreshedCheckpointListener.refreshedCheckpoint.get();
    }

    private final Object refreshIfNeededMutex = new Object();

    /**
     * Refresh this engine **internally** iff the requesting seq_no is greater than the last refreshed checkpoint.
     */
    protected final void refreshIfNeeded(String source, long requestingSeqNo) {
        if (lastRefreshedCheckpoint() < requestingSeqNo) {
            synchronized (refreshIfNeededMutex) {
                if (lastRefreshedCheckpoint() < requestingSeqNo) {
                    refreshInternalSearcher(source, true);
                }
            }
        }
    }

    private final class LastRefreshedCheckpointListener implements ReferenceManager.RefreshListener {
        final AtomicLong refreshedCheckpoint;
        private long pendingCheckpoint;

        LastRefreshedCheckpointListener(long initialLocalCheckpoint) {
            this.refreshedCheckpoint = new AtomicLong(initialLocalCheckpoint);
        }

        @Override
        public void beforeRefresh() {
            // all changes until this point should be visible after refresh
            pendingCheckpoint = localCheckpointTracker.getProcessedCheckpoint();
        }

        @Override
        public void afterRefresh(boolean didRefresh) {
            if (didRefresh) {
                updateRefreshedCheckpoint(pendingCheckpoint);
            }
        }

        void updateRefreshedCheckpoint(long checkpoint) {
            refreshedCheckpoint.accumulateAndGet(checkpoint, Math::max);
            assert refreshedCheckpoint.get() >= checkpoint : refreshedCheckpoint.get() + " < " + checkpoint;
        }
    }

    @Override
    public final long getMaxSeenAutoIdTimestamp() {
        return maxSeenAutoIdTimestamp.get();
    }

    @Override
    public final void updateMaxUnsafeAutoIdTimestamp(long newTimestamp) {
        updateAutoIdTimestamp(newTimestamp, true);
    }

    private void updateAutoIdTimestamp(long newTimestamp, boolean unsafe) {
        assert newTimestamp >= -1 : "invalid timestamp [" + newTimestamp + "]";
        maxSeenAutoIdTimestamp.accumulateAndGet(newTimestamp, Math::max);
        if (unsafe) {
            maxUnsafeAutoIdTimestamp.accumulateAndGet(newTimestamp, Math::max);
        }
        assert maxUnsafeAutoIdTimestamp.get() <= maxSeenAutoIdTimestamp.get();
    }

    @Override
    public long getMaxSeqNoOfUpdatesOrDeletes() {
        return maxSeqNoOfUpdatesOrDeletes.get();
    }

    @Override
    public void advanceMaxSeqNoOfUpdatesOrDeletes(long maxSeqNoOfUpdatesOnPrimary) {
        if (maxSeqNoOfUpdatesOnPrimary == UNASSIGNED_SEQ_NO) {
            assert false : "max_seq_no_of_updates on primary is unassigned";
            throw new IllegalArgumentException("max_seq_no_of_updates on primary is unassigned");
        }
        this.maxSeqNoOfUpdatesOrDeletes.accumulateAndGet(maxSeqNoOfUpdatesOnPrimary, Math::max);
    }

    private boolean assertMaxSeqNoOfUpdatesIsAdvanced(BytesRef id, long seqNo, boolean allowDeleted, boolean relaxIfGapInSeqNo) {
        final long maxSeqNoOfUpdates = getMaxSeqNoOfUpdatesOrDeletes();
        // We treat a delete on the tombstones on replicas as a regular document, then use updateDocument (not addDocument).
        if (allowDeleted) {
            final VersionValue versionValue = versionMap.getVersionForWriteForAssert(id);
            if (versionValue != null && versionValue.isDelete()) {
                return true;
            }
        }
        // Operations can be processed on a replica in a different order than on the primary. If the order on the primary is index-1,
        // delete-2, index-3, and the order on a replica is index-1, index-3, delete-2, then the msu of index-3 on the replica is 2
        // even though it is an update (overwrites index-1). We should relax this assertion if there is a pending gap in the seq_no.
        if (relaxIfGapInSeqNo && localCheckpointTracker.getProcessedCheckpoint() < maxSeqNoOfUpdates) {
            return true;
        }
        assert seqNo <= maxSeqNoOfUpdates : "id=" + id + " seq_no=" + seqNo + " msu=" + maxSeqNoOfUpdates;
        return true;
    }

    /**
     * Restores the live version map and local checkpoint of this engine using documents (including soft-deleted)
     * after the local checkpoint in the safe commit. This step ensures the live version map and checkpoint tracker
     * are in sync with the Lucene commit.
     */
    private void restoreVersionMapAndCheckpointTracker(DirectoryReader directoryReader, IndexVersion indexVersionCreated, IdLoader idLoader)
        throws IOException {
        final boolean sliceEnabled = engineConfig.getIndexSettings().isSliceEnabled();
        final IndexSearcher searcher = new IndexSearcher(directoryReader);
        searcher.setQueryCache(null);
        final Query query = new BooleanQuery.Builder().add(
            SeqNoFieldMapper.rangeQueryForSeqNo(
                engineConfig.getIndexSettings().seqNoIndexOptions(),
                getPersistedLocalCheckpoint() + 1,
                Long.MAX_VALUE
            ),
            BooleanClause.Occur.MUST
        )
            .add(Queries.newNonNestedFilter(indexVersionCreated), BooleanClause.Occur.MUST) // exclude non-root nested documents
            .build();
        final Weight weight = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1.0f);
        final StoredFieldLoader storedFieldLoader = StoredFieldLoader.fromSpecSequential(new StoredFieldsSpec(false, true, Set.of("_id")));
        final boolean columnar = engineConfig.getMapperService().mappingLookup().isColumnarId();
        for (LeafReaderContext leaf : directoryReader.leaves()) {
            final Scorer scorer = weight.scorer(leaf);
            if (scorer == null) {
                continue;
            }
            final CombinedDocValues dv = new CombinedDocValues(leaf.reader());
            final DocIdSetIterator iterator = scorer.iterator();
            var leafStoredFieldLoader = storedFieldLoader.getLoader(leaf, null);
            var leafIdLoader = idLoader.leaf(leafStoredFieldLoader, leaf.reader(), null);
            // For columnar, the BinaryDocValues bytes ARE the compound uid (deep-copied so the buffer can advance).
            // For stored, leafStoredFieldLoader.id() decodes via Uid.decodeId to "id#slice" which we re-encode.
            final BinaryDocValues sliceColumnarIdDV = (sliceEnabled && columnar)
                ? DocValues.getBinary(leaf.reader(), IdFieldMapper.NAME)
                : null;

            for (int docId = iterator.nextDoc(); docId != DocIdSetIterator.NO_MORE_DOCS; docId = iterator.nextDoc()) {
                final long primaryTerm = dv.docPrimaryTerm(docId);
                final long seqNo = dv.docSeqNo(docId);
                localCheckpointTracker.markSeqNoAsProcessed(seqNo);
                localCheckpointTracker.markSeqNoAsPersisted(seqNo);
                leafStoredFieldLoader.advanceTo(docId);
                final boolean isTombstone = dv.isTombstone(docId);

                final String id;
                final BytesRef uid;
                if (sliceEnabled) {
                    if (columnar) {
                        uid = sliceColumnarIdDV.advanceExact(docId) ? BytesRef.deepCopyOf(sliceColumnarIdDV.binaryValue()) : null;
                    } else {
                        final String compoundIdStr = leafStoredFieldLoader.id();
                        uid = compoundIdStr != null ? Uid.encodeId(compoundIdStr) : null;
                    }
                    if (uid == null) {
                        // A doc-values update history document carries no _id (its uid rides in the payload) and is not a tombstone. It
                        // holds no live-document identity to restore, so skip it; its sequence number was already marked above.
                        assert isTombstone || dv.isDocValuesUpdate(docId)
                            : "document [" + docId + "] has no _id but is neither a tombstone nor a doc-values update history document";
                        continue;
                    }
                    id = SliceIdFieldMapper.decodeCompoundId(uid);
                } else {
                    id = leafIdLoader.getId(docId);
                    if (id == null) {
                        // A doc-values update history document carries no _id (its uid rides in the payload) and is not a tombstone. It
                        // holds no live-document identity to restore, so skip it; its sequence number was already marked above.
                        assert isTombstone || dv.isDocValuesUpdate(docId)
                            : "document [" + docId + "] has no _id but is neither a tombstone nor a doc-values update history document";
                        continue;
                    }
                    uid = Uid.encodeId(id);
                }
                try (Releasable ignored = versionMap.acquireLock(uid)) {
                    final VersionValue curr = versionMap.getUnderLock(uid);
                    if (curr == null || compareOpToVersionMapOnSeqNo(id, seqNo, primaryTerm, curr) == OpVsLuceneDocStatus.OP_NEWER) {
                        if (isTombstone) {
                            // use 0L for the start time so we can prune this delete tombstone quickly
                            // when the local checkpoint advances (i.e., after a recovery completed).
                            final long startTime = 0L;
                            versionMap.putDeleteUnderLock(uid, new DeleteVersionValue(dv.docVersion(docId), seqNo, primaryTerm, startTime));
                        } else {
                            versionMap.putIndexUnderLock(uid, new IndexVersionValue(null, dv.docVersion(docId), seqNo, primaryTerm));
                        }
                    }
                }
            }
        }
        // remove live entries in the version map
        refresh("restore_version_map_and_checkpoint_tracker", SearcherScope.INTERNAL, true);
    }

    @Override
    public ShardLongFieldRange getRawFieldRange(String field) {
        return ShardLongFieldRange.UNKNOWN;
    }

    /**
     * Add a listener for the translog location. The listener is notified when a commit covering the translog location
     * is flushed (see also {@link #flushHoldingLock}). NOTE that flush does _not_ imply commit durability.
     * If commit durability is desired, the caller must handle it separately.
     */
    @Override
    public void addFlushListener(Translog.Location location, ActionListener<Long> listener) {
        this.flushListener.addOrNotify(location, new ActionListener<>() {
            @Override
            public void onResponse(Long generation) {
                // No need to wait for commit durability since the ONLY caller is PostWriteRefresh which
                // requires the commit generation to be visible to search shards. Visibility does not require
                // special logic for durability since nodes can talk to each other directly (RCO).
                checkGenerationFlushed(generation, listener.map(v -> generation));
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }
        });
    }

    private void checkGenerationFlushed(long generation, ActionListener<Void> listener) {
        try {
            ensureOpen();
        } catch (AlreadyClosedException e) {
            listener.onFailure(e);
            return;
        }
        if (lastCommittedSegmentInfos.getGeneration() < generation) {
            listener.onFailure(new IllegalStateException("Cannot wait on generation which has not been committed"));
        } else {
            listener.onResponse(null);
        }
    }

    /**
     * This method is meant to be overridden by subclasses that require special logic to ensure commit durability.
     * The default implementation is basically a NOOP.
     */
    protected void waitForCommitDurability(long generation, ActionListener<Void> listener) {
        checkGenerationFlushed(generation, listener);
    }

    /**
     * The segment generation up to which (inclusive) commits contain every operation that was indexed while the
     * live version map was unsafe. Such operations have no version map entry, so a real-time get that misses the
     * version map is only safe to serve from a searcher that includes this generation. Monotonically increasing.
     */
    public long getLastUnsafeSegmentGenerationForGets() {
        return lastUnsafeSegmentGenerationForGets.get();
    }

    protected LiveVersionMapArchive createLiveVersionMapArchive() {
        return LiveVersionMapArchive.NOOP_ARCHIVE;
    }

    protected LiveVersionMapArchive getLiveVersionMapArchive() {
        return liveVersionMapArchive;
    }

    // Visible for testing purposes only
    public LiveVersionMap getLiveVersionMap() {
        return versionMap;
    }

    protected long getPreCommitSegmentGeneration() {
        return preCommitSegmentGeneration.get();
    }

    protected <T> T performActionWithDirectoryReader(SearcherScope scope, CheckedFunction<DirectoryReader, T, IOException> action)
        throws EngineException {
        assert scope == SearcherScope.INTERNAL : "performActionWithDirectoryReader(...) isn't prepared for external usage";
        if (store.tryIncRef() == false) {
            throw new AlreadyClosedException(shardId + " store is closed", failedEngine.get());
        }
        try {
            ReferenceManager<ElasticsearchDirectoryReader> referenceManager = getReferenceManager(scope);
            ElasticsearchDirectoryReader acquire = referenceManager.acquire();
            try {
                return action.apply(acquire);
            } finally {
                referenceManager.release(acquire);
            }
        } catch (AlreadyClosedException ex) {
            throw ex;
        } catch (Exception ex) {
            maybeFailEngine("perform_action_directory_reader", ex);
            ensureOpen(ex); // throw EngineCloseException here if we are already closed
            logger.error("failed to perform action with directory reader", ex);
            throw new EngineException(shardId, "failed to perform action with directory reader", ex);
        } finally {
            store.decRef();
        }
    }

    protected long estimateMergeBytes(MergePolicy.OneMerge merge) {
        try (Searcher searcher = acquireSearcher("merge_memory_estimation", SearcherScope.INTERNAL)) {
            return MergeMemoryEstimator.estimateMergeMemory(merge, searcher.getIndexReader());
        } catch (AlreadyClosedException e) {
            // Can't estimate if the searcher is closed
            return 0L;
        }
    }

    // Used to clean up unowned documents. Client-visible deletes should always be soft deletes.
    protected void deleteByQuery(ShardSplittingQuery query) throws Exception {
        indexWriter.deleteDocuments(query);
    }

    private boolean sequenceNumbersAreDisabled() {
        return engineConfig.getIndexSettings().sequenceNumbersDisabled();
    }

    protected void notifyLastDocIdAndVersionLookup() {}
}
