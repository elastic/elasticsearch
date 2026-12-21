/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.IndexCommit;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCache;
import org.apache.lucene.search.QueryCachingPolicy;
import org.apache.lucene.search.ReferenceManager;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.DenseLiveDocs;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.LiveDocs;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.SetOnce;
import org.apache.lucene.util.SparseLiveDocs;
import org.apache.lucene.util.bkd.BKDConfig;
import org.apache.lucene.util.bkd.BKDReader;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.flush.FlushRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.UnsafePlainActionFuture;
import org.elasticsearch.action.support.replication.StaleRequestException;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterApplierService;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader;
import org.elasticsearch.common.lucene.uid.Versions;
import org.elasticsearch.common.lucene.uid.VersionsAndSeqNoResolver;
import org.elasticsearch.common.lucene.uid.VersionsAndSeqNoResolver.DocIdAndVersion;
import org.elasticsearch.common.metrics.CounterMetric;
import org.elasticsearch.common.util.concurrent.ReleasableLock;
import org.elasticsearch.common.util.concurrent.UncategorizedExecutionException;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.index.codec.FieldInfosWithUsages;
import org.elasticsearch.index.codec.TrackingPostingsInMemoryBytesCodec;
import org.elasticsearch.index.mapper.BatchMappingContext;
import org.elasticsearch.index.mapper.DocumentParser;
import org.elasticsearch.index.mapper.DocumentSource;
import org.elasticsearch.index.mapper.DynamicMappingUpdate;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.mapper.vectors.SparseVectorFieldMapper;
import org.elasticsearch.index.merge.MergeStats;
import org.elasticsearch.index.seqno.SeqNoStats;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.DenseVectorStats;
import org.elasticsearch.index.shard.DocsStats;
import org.elasticsearch.index.shard.EngineResetLock;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardFieldStats;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardLongFieldRange;
import org.elasticsearch.index.shard.SparseVectorStats;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.index.translog.TranslogStats;
import org.elasticsearch.indices.IndexingMemoryController;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.plugins.internal.XContentMeteringParserDecorator;
import org.elasticsearch.search.suggest.completion.CompletionStats;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.Transports;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongConsumer;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;

public abstract class Engine implements Closeable {

    public static final String HISTORY_UUID_KEY = "history_uuid";
    public static final String FORCE_MERGE_UUID_KEY = "force_merge_uuid";
    public static final String MIN_RETAINED_SEQNO = "min_retained_seq_no";
    public static final String MAX_UNSAFE_AUTO_ID_TIMESTAMP_COMMIT_ID = "max_unsafe_auto_id_timestamp";
    // Field name that stores the Elasticsearch version in Lucene commit user data, representing
    // the version that was used to write the commit (and thus a max version for the underlying segments).
    public static final String ES_VERSION = "es_version";
    public static final String SEARCH_SOURCE = "search"; // TODO: Make source of search enum?
    public static final String CAN_MATCH_SEARCH_SOURCE = "can_match";
    protected static final String DOC_STATS_SOURCE = "doc_stats";
    protected static final String SEGMENTS_STATS_SOURCE = "segments_stats";
    protected static final String FIELD_HAS_VALUE_SOURCE = "field_has_value";
    public static final long UNKNOWN_PRIMARY_TERM = -1L;
    public static final String ROOT_DOC_FIELD_NAME = "__root_doc_for_nested";
    private static final long BKD_READER_BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(BKDReader.class);
    private static final long BKD_CONFIG_BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(BKDConfig.class);

    protected final ShardId shardId;
    protected final Logger logger;
    protected final EngineConfig engineConfig;
    protected final Store store;
    protected final AtomicBoolean isClosed = new AtomicBoolean(false);
    private final CountDownLatch closedLatch = new CountDownLatch(1);
    protected final EventListener eventListener;
    protected final ReentrantLock failEngineLock = new ReentrantLock();
    protected final SetOnce<Exception> failedEngine = new SetOnce<>();
    protected final boolean enableRecoverySource;
    // This should only be enabled in serverless. In stateful clusters, where we have
    // indexing replicas, if pause throttling gets enabled on replicas, it will indirectly
    // pause the primary as well which might prevent us from relocating the primary shard.
    protected final boolean pauseIndexingOnThrottle;

    private final AtomicBoolean isClosing = new AtomicBoolean();
    private final SubscribableListener<Void> drainOnCloseListener = new SubscribableListener<>();
    private final RefCounted ensureOpenRefs = AbstractRefCounted.of(() -> drainOnCloseListener.onResponse(null));
    private final Releasable releaseEnsureOpenRef = ensureOpenRefs::decRef; // reuse this to avoid allocation for each op

    private final boolean isStateless;

    private final DenseVectorStatsCache denseVectorStatsCache = new DenseVectorStatsCache();

    /*
     * on {@code lastWriteNanos} we use System.nanoTime() to initialize this since:
     *  - we use the value for figuring out if the shard / engine is active so if we startup and no write has happened yet we still
     *    consider it active for the duration of the configured active to inactive period. If we initialize to 0 or Long.MAX_VALUE we
     *    either immediately or never mark it inactive if no writes at all happen to the shard.
     *  - we also use this to flush big-ass merges on an inactive engine / shard but if we we initialize 0 or Long.MAX_VALUE we either
     *    immediately or never commit merges even though we shouldn't from a user perspective (this can also have funky side effects in
     *    tests when we open indices with lots of segments and suddenly merges kick in.
     *  NOTE: don't use this value for anything accurate it's a best effort for freeing up diskspace after merges and on a shard level to
     *  reduce index buffer sizes on inactive shards.
     */
    protected volatile long lastWriteNanos = System.nanoTime();

    protected Engine(EngineConfig engineConfig) {
        Objects.requireNonNull(engineConfig.getStore(), "Store must be provided to the engine");

        this.engineConfig = engineConfig;
        this.shardId = engineConfig.getShardId();
        this.store = engineConfig.getStore();
        // we use the engine class directly here to make sure all subclasses have the same logger name
        this.logger = Loggers.getLogger(Engine.class, engineConfig.getShardId());
        this.eventListener = engineConfig.getEventListener();
        this.enableRecoverySource = RecoverySettings.INDICES_RECOVERY_SOURCE_ENABLED_SETTING.get(
            engineConfig.getIndexSettings().getSettings()
        );
        this.pauseIndexingOnThrottle = IndexingMemoryController.PAUSE_INDEXING_ON_THROTTLE.get(
            engineConfig.getIndexSettings().getSettings()
        );

        this.isStateless = DiscoveryNode.isStateless(engineConfig.getIndexSettings().getNodeSettings());
    }

    /**
     * Reads an {@code IndexVersion} from an {@code es_version} metadata string
     */
    public static IndexVersion readIndexVersion(String esVersion) {
        if (esVersion.contains(".")) {
            // backwards-compatible Version-style
            org.elasticsearch.Version v = org.elasticsearch.Version.fromString(esVersion);
            assert v.onOrBefore(org.elasticsearch.Version.V_8_11_0);
            return IndexVersion.fromId(v.id);
        } else {
            return IndexVersion.fromId(Integer.parseInt(esVersion));
        }
    }

    public final EngineConfig config() {
        return engineConfig;
    }

    public abstract SegmentInfos getLastCommittedSegmentInfos();

    public MergeStats getMergeStats() {
        return new MergeStats();
    }

    /** returns the history uuid for the engine */
    public abstract String getHistoryUUID();

    /** Returns how many bytes we are currently moving from heap to disk */
    public abstract long getWritingBytes();

    /**
     * Returns the {@link CompletionStats} for this engine
     */
    public abstract CompletionStats completionStats(String... fieldNamePatterns);

    /**
     * Returns the {@link DocsStats} for this engine
     */
    public DocsStats docStats() {
        // we calculate the doc stats based on the internal searcher that is more up-to-date and not subject
        // to external refreshes. For instance we don't refresh an external searcher if we flush and indices with
        // index.refresh_interval=-1 won't see any doc stats updates at all. This change will give more accurate statistics
        // when indexing but not refreshing in general. Yet, if a refresh happens the internal searcher is refresh as well so we are
        // safe here.
        try (Searcher searcher = acquireSearcher(DOC_STATS_SOURCE, SearcherScope.INTERNAL)) {
            return docsStats(searcher.getIndexReader());
        }
    }

    protected final DocsStats docsStats(IndexReader indexReader) {
        long numDocs = 0;
        long numDeletedDocs = 0;
        long sizeInBytes = 0;
        // we don't wait for a pending refreshes here since it's a stats call instead we mark it as accessed only which will cause
        // the next scheduled refresh to go through and refresh the stats as well
        for (LeafReaderContext readerContext : indexReader.leaves()) {
            // we go on the segment level here to get accurate numbers
            final SegmentReader segmentReader = Lucene.segmentReader(readerContext.reader());
            SegmentCommitInfo info = segmentReader.getSegmentInfo();
            numDocs += readerContext.reader().numDocs();
            numDeletedDocs += readerContext.reader().numDeletedDocs();
            try {
                sizeInBytes += info.sizeInBytes();
            } catch (IOException e) {
                logger.trace(() -> "failed to get size for [" + info.info.name + "]", e);
            }
        }
        return new DocsStats(numDocs, numDeletedDocs, sizeInBytes);
    }

    /**
     * @throws AlreadyClosedException if the shard is closed
     */
    public ShardFieldStats shardFieldStats() {
        try (var searcher = acquireSearcher("shard_field_stats", Engine.SearcherScope.INTERNAL)) {
            return shardFieldStats(searcher.getLeafContexts(), isStateless);
        }
    }

    /**
     * @throws AlreadyClosedException if the shard is closed
     */
    public FieldInfos shardFieldInfos() {
        try (var searcher = acquireSearcher(FIELD_HAS_VALUE_SOURCE)) {
            return FieldInfos.getMergedFieldInfos(searcher.getIndexReader());
        }
    }

    protected static ShardFieldStats shardFieldStats(List<LeafReaderContext> leaves, boolean isStateless) {
        int numSegments = 0;
        int totalFields = 0;
        long usages = 0;
        long totalPostingBytes = 0;
        long totalLiveDocsBytes = 0;
        long totalPointsBytes = 0;

        for (LeafReaderContext leaf : leaves) {
            numSegments++;
            var fieldInfos = leaf.reader().getFieldInfos();
            totalFields += fieldInfos.size();
            if (fieldInfos instanceof FieldInfosWithUsages ft) {
                if (usages != -1) {
                    usages += ft.getTotalUsages();
                }
            } else {
                usages = -1;
            }
            if (isStateless) {
                SegmentReader segmentReader = Lucene.tryUnwrapSegmentReader(leaf.reader());
                if (segmentReader != null) {
                    String postingBytes = segmentReader.getSegmentInfo().info.getAttribute(
                        TrackingPostingsInMemoryBytesCodec.IN_MEMORY_POSTINGS_BYTES_KEY
                    );
                    if (postingBytes != null) {
                        totalPostingBytes += Long.parseLong(postingBytes);
                    }
                    var liveDocs = segmentReader.getLiveDocs();
                    if (liveDocs != null) {
                        assert validateLiveDocsClass(liveDocs);
                        long liveDocsBytes = getLiveDocsBytes(liveDocs);
                        totalLiveDocsBytes += liveDocsBytes;
                    }
                    totalPointsBytes += getPointsBytes(fieldInfos);
                }
            }
        }
        return new ShardFieldStats(numSegments, totalFields, usages, totalPostingBytes, totalLiveDocsBytes, totalPointsBytes);
    }

    private static long getPointsBytes(FieldInfos fieldInfos) {
        long totalPointsBytes = 0;
        for (FieldInfo fieldInfo : fieldInfos) {
            if (fieldInfo.getPointDimensionCount() > 0) {
                totalPointsBytes += getBKDReaderBytes(fieldInfo);
            }
        }
        return totalPointsBytes;
    }

    private static long getBKDReaderBytes(FieldInfo fieldInfo) {
        // On construction, the BKDReader constructs two byte arrays each of size packedIndexBytesLength. We add that to
        // the base shallow size of the BKDReader and BKDConfig to get an estimate of the total memory used by the BKDReader.
        // The IndexInputs in the BKDReader are an abstract class so we don't estimate their size due to differing concrete implementations.
        int packedIndexBytesLength = fieldInfo.getPointIndexDimensionCount() * fieldInfo.getPointNumBytes();
        return BKD_READER_BASE_RAM_BYTES_USED + BKD_CONFIG_BASE_RAM_BYTES_USED + 2 * byteArrayRamBytesUsed(packedIndexBytesLength);
    }

    private static long byteArrayRamBytesUsed(int length) {
        return RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) Byte.BYTES * length);
    }

    // Would prefer to use FixedBitSet#ramBytesUsed() however FixedBits / Bits interface don't expose that.
    // This simulates FixedBitSet#ramBytesUsed() does:
    private static long getLiveDocsBytes(Bits liveDocs) {
        if (liveDocs instanceof DenseLiveDocs dld) {
            return dld.ramBytesUsed();
        }
        if (liveDocs instanceof SparseLiveDocs sld) {
            return sld.ramBytesUsed();
        }
        int words = FixedBitSet.bits2words(liveDocs.length());
        return ShardFieldStats.FIXED_BITSET_BASE_RAM_BYTES_USED + RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) Long.BYTES * words
        );
    }

    private static boolean validateLiveDocsClass(Bits liveDocs) {
        if (liveDocs instanceof LiveDocs) {
            return true;
        }
        // These classes are package protected in Lucene and therefor we compare fully qualified classnames as strings here:
        String fullClassName = liveDocs.getClass().getName();
        assert fullClassName.equals("org.apache.lucene.util.FixedBits")
            || fullClassName.contains("org.apache.lucene.tests.codecs.asserting.AssertingLiveDocsFormat$Asserting")
            || fullClassName.contains("org.apache.lucene.tests.codecs.asserting.AssertLeafReader$Asserting")
            : "unexpected class [" + fullClassName + "]";
        return true;
    }

    /**
     * Returns the {@link DenseVectorStats} for this engine. On stateless the vector counts are not collected, see
     * {@link DenseVectorStatsCache}.
     */
    public DenseVectorStats denseVectorStats(MappingLookup mappingLookup) {
        if (mappingLookup == null) {
            return new DenseVectorStats();
        }

        List<DenseVectorFieldMapper> fields = new ArrayList<>();
        for (Mapper mapper : mappingLookup.fieldMappers()) {
            if (mapper instanceof DenseVectorFieldMapper denseVectorFieldMapper) {
                fields.add(denseVectorFieldMapper);
            }
        }
        if (fields.isEmpty()) {
            return new DenseVectorStats(0);
        }
        try (Searcher searcher = acquireSearcher(DOC_STATS_SOURCE, SearcherScope.INTERNAL)) {
            return denseVectorStats(searcher.getIndexReader(), fields);
        }
    }

    protected final DenseVectorStats denseVectorStats(IndexReader indexReader, List<DenseVectorFieldMapper> fields) {
        // we don't wait for a pending refreshes here since it's a stats call instead we mark it as accessed only which will cause
        // the next scheduled refresh to go through and refresh the stats as well
        final List<String> fieldNames = new ArrayList<>(fields.size());
        for (var fieldMapper : fields) {
            fieldNames.add(fieldMapper.fullPath());
        }
        var stats = new DenseVectorStats();
        for (LeafReaderContext readerContext : indexReader.leaves()) {
            try {
                // counting vectors opens their values, which on a remote-backed directory fetches a cache region per
                // field per segment; off-heap sizes come from field metadata and are always cheap
                stats.add(denseVectorStatsCache.get(readerContext.reader(), fieldNames, isStateless == false));
            } catch (IOException e) {
                logger.trace(() -> "failed to get dense vector stats for [" + readerContext + "]", e);
            }
        }
        return stats;
    }

    /**
     * Returns the {@link SparseVectorStats} for this engine
     */
    public SparseVectorStats sparseVectorStats(MappingLookup mappingLookup) {
        if (mappingLookup == null) {
            return new SparseVectorStats(0);
        }
        List<BytesRef> fields = new ArrayList<>();
        for (Mapper mapper : mappingLookup.fieldMappers()) {
            if (mapper instanceof SparseVectorFieldMapper) {
                fields.add(new BytesRef(mapper.fullPath()));
            }
        }
        if (fields.isEmpty()) {
            return new SparseVectorStats(0);
        }
        Collections.sort(fields);
        try (Searcher searcher = acquireSearcher(DOC_STATS_SOURCE, SearcherScope.INTERNAL)) {
            return sparseVectorStats(searcher.getIndexReader(), fields);
        }
    }

    protected final SparseVectorStats sparseVectorStats(IndexReader indexReader, List<BytesRef> fields) {
        long valueCount = 0;
        // we don't wait for a pending refreshes here since it's a stats call instead we mark it as accessed only which will cause
        // the next scheduled refresh to go through and refresh the stats as well
        for (LeafReaderContext readerContext : indexReader.leaves()) {
            try {
                valueCount += getSparseVectorValueCount(readerContext.reader(), fields);
            } catch (IOException e) {
                logger.trace(() -> "failed to get sparse vector stats for [" + readerContext + "]", e);
            }
        }
        return new SparseVectorStats(valueCount);
    }

    private long getSparseVectorValueCount(final LeafReader atomicReader, List<BytesRef> fields) throws IOException {
        long count = 0;
        for (var fieldNameBR : fields) {
            var fieldName = fieldNameBR.utf8ToString();
            var fi = atomicReader.getFieldInfos().fieldInfo(fieldName);
            if (fi == null) {
                continue;
            }
            Terms terms = atomicReader.terms(fieldName);
            if (terms != null) {
                count += terms.getDocCount();
            }
        }
        return count;
    }

    /**
     * Performs the pre-closing checks on the {@link Engine}.
     *
     * @throws IllegalStateException if the sanity checks failed
     */
    public void verifyEngineBeforeIndexClosing() throws IllegalStateException {
        final long globalCheckpoint = engineConfig.getGlobalCheckpointSupplier().getAsLong();
        final long maxSeqNo = getMaxSeqNo();
        if (globalCheckpoint != maxSeqNo) {
            throw new IllegalStateException(
                "Global checkpoint ["
                    + globalCheckpoint
                    + "] mismatches maximum sequence number ["
                    + maxSeqNo
                    + "] on index shard "
                    + shardId
            );
        }
    }

    public interface IndexCommitListener {

        /**
         * This method is invoked each time a new Lucene commit is created through this engine. Note that commits are notified in order. The
         * {@link IndexCommitRef} prevents the {@link IndexCommitRef} files to be deleted from disk until the reference is closed. As such,
         * the listener must close the reference as soon as it is done with it.
         *
         * @param shardId         the {@link ShardId} of shard
         * @param store           the index shard store
         * @param primaryTerm     the shard's primary term value
         * @param indexCommitRef  a reference on the newly created index commit
         * @param additionalFiles the set of filenames that are added by the new commit
         */
        void onNewCommit(ShardId shardId, Store store, long primaryTerm, IndexCommitRef indexCommitRef, Set<String> additionalFiles);

        /**
         * This method is invoked after the policy deleted the given {@link IndexCommit}. A listener is never notified of a deleted commit
         * until the corresponding {@link Engine.IndexCommitRef} received through {@link #onNewCommit} has been closed; closing which in
         * turn can call this method directly.
         *
         * @param shardId the {@link ShardId} of shard
         * @param deletedCommit the deleted {@link IndexCommit}
         */
        void onIndexCommitDelete(ShardId shardId, IndexCommit deletedCommit);
    }

    /**
     * A throttling class that can be activated, causing the
     * {@code acquireThrottle} method to block on a lock when throttling
     * is enabled
     */
    protected static final class IndexThrottle {
        private static final Logger logger = LogManager.getLogger(IndexThrottle.class);
        private final CounterMetric throttleTimeMillisMetric = new CounterMetric();
        private volatile long startOfThrottleNS;
        private static final ReleasableLock NOOP_LOCK = new ReleasableLock(new NoOpLock());
        // This lock throttles indexing to 1 thread (per shard)
        private final ReleasableLock lockReference = new ReleasableLock(new ReentrantLock());
        // This lock pauses indexing completely (on a per shard basis)
        private final Lock pauseIndexingLock = new ReentrantLock();
        private final Condition pauseCondition = pauseIndexingLock.newCondition();
        private final ReleasableLock pauseLockReference = new ReleasableLock(pauseIndexingLock);
        private volatile AtomicBoolean suspendThrottling = new AtomicBoolean();

        // Should throttling pause indexing ? This is decided by the
        // IndexingMemoryController#PAUSE_INDEXING_ON_THROTTLE setting for this node.
        private final boolean pauseWhenThrottled;
        private volatile ReleasableLock lock = NOOP_LOCK;

        public IndexThrottle(boolean pause) {
            pauseWhenThrottled = pause;
        }

        public Releasable acquireThrottle() {
            var lockCopy = this.lock;
            if (lockCopy == pauseLockReference) {
                try (var ignored = pauseLockReference.acquire()) {
                    // If pause throttling is activated and not temporarily suspended
                    while ((lock == pauseLockReference) && (suspendThrottling.getAcquire() == false)) {
                        logger.trace("Waiting on pause indexing lock");
                        pauseCondition.await();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                } finally {
                    logger.trace("Acquired pause indexing lock");
                }
                return (() -> {});
            } else {
                return lockCopy.acquire();
            }
        }

        /** Activate throttling, which switches the lock to be a real lock */
        public void activate() {
            assert lock == NOOP_LOCK : "throttling activated while already active";
            startOfThrottleNS = System.nanoTime();
            if (pauseWhenThrottled) {
                lock = pauseLockReference;
                logger.trace("Activated index throttling pause");
            } else {
                lock = lockReference;
            }
        }

        /** Deactivate throttling, which switches the lock to be an always-acquirable NoOpLock */
        public void deactivate() {
            assert lock != NOOP_LOCK : "throttling deactivated but not active";

            lock = NOOP_LOCK;
            if (pauseWhenThrottled) {
                // Signal the threads that are waiting on pauseCondition
                try (Releasable releasableLock = pauseLockReference.acquire()) {
                    pauseCondition.signalAll();
                }
                logger.trace("Deactivated index throttling pause");
            }

            assert startOfThrottleNS > 0 : "Bad state of startOfThrottleNS";
            long throttleTimeNS = System.nanoTime() - startOfThrottleNS;
            if (throttleTimeNS >= 0) {
                // Paranoia (System.nanoTime() is supposed to be monotonic): time slip may have occurred but never want
                // to add a negative number
                throttleTimeMillisMetric.inc(TimeValue.nsecToMSec(throttleTimeNS));
            }
        }

        long getThrottleTimeInMillis() {
            long currentThrottleNS = 0;
            if (isThrottled() && startOfThrottleNS != 0) {
                currentThrottleNS += System.nanoTime() - startOfThrottleNS;
                if (currentThrottleNS < 0) {
                    // Paranoia (System.nanoTime() is supposed to be monotonic): time slip must have happened, have to ignore this value
                    currentThrottleNS = 0;
                }
            }
            return throttleTimeMillisMetric.count() + TimeValue.nsecToMSec(currentThrottleNS);
        }

        boolean isThrottled() {
            return lock != NOOP_LOCK;
        }

        boolean isIndexingPaused() {
            return (lock == pauseLockReference);
        }

        /** Suspend throttling to allow another task such as relocation to acquire all indexing permits */
        public void suspendThrottle() {
            if (pauseWhenThrottled) {
                try (Releasable ignored = pauseLockReference.acquire()) {
                    suspendThrottling.setRelease(true);
                    pauseCondition.signalAll();
                }
            }
        }

        /** Reverse what was done in {@link #suspendThrottle()} */
        public void resumeThrottle() {
            if (pauseWhenThrottled) {
                try (Releasable ignored = pauseLockReference.acquire()) {
                    suspendThrottling.setRelease(false);
                    pauseCondition.signalAll();
                }
            }
        }

        boolean throttleLockIsHeldByCurrentThread() { // to be used in assertions and tests only
            if (isThrottled()) {
                return lock.isHeldByCurrentThread();
            }
            return false;
        }
    }

    /**
     * Returns the number of milliseconds this engine was under index throttling.
     */
    public abstract long getIndexThrottleTimeInMillis();

    /**
     * Returns the <code>true</code> iff this engine is currently under index throttling.
     *
     * @see #getIndexThrottleTimeInMillis()
     */
    public abstract boolean isThrottled();

    /**
     * Trims translog for terms below <code>belowTerm</code> and seq# above <code>aboveSeqNo</code>
     *
     * @see Translog#trimOperations(long, long)
     */
    public abstract void trimOperationsFromTranslog(long belowTerm, long aboveSeqNo) throws EngineException;

    /**
     * Returns the total time flushes have been executed excluding waiting on locks.
     */
    public long getTotalFlushTimeExcludingWaitingOnLockInMillis() {
        return 0;
    }

    /** A Lock implementation that always allows the lock to be acquired */
    protected static final class NoOpLock implements Lock {

        @Override
        public void lock() {}

        @Override
        public void lockInterruptibly() throws InterruptedException {}

        @Override
        public boolean tryLock() {
            return true;
        }

        @Override
        public boolean tryLock(long time, TimeUnit unit) throws InterruptedException {
            return true;
        }

        @Override
        public void unlock() {}

        @Override
        public Condition newCondition() {
            throw new UnsupportedOperationException("NoOpLock can't provide a condition");
        }
    }

    /**
     * Perform document index operation on the engine
     * @param index operation to perform
     * @return {@link IndexResult} containing updated translog location, version and
     * document specific failures
     *
     * Note: engine level failures (i.e. persistent engine failures) are thrown
     */
    public abstract IndexResult index(Index index) throws IOException;

    /**
     * Perform a batch of document index operations on the engine
     * @param batch operations to perform, with their mapped columns
     * @return one {@link IndexResult} per operation, in batch order. Document specific failures are reported as failed
     * results. So are operations the engine did not attempt because an earlier operation of the batch hit a failure
     * while the engine stayed healthy; those carry no sequence number.
     */
    public List<IndexResult> indexBatch(EngineBatch batch) throws IOException {
        throw new UnsupportedOperationException("batch indexing is not supported by this engine");
    }

    /**
     * Perform document delete operation on the engine
     * @param delete operation to perform
     * @return {@link DeleteResult} containing updated translog location, version and
     * document specific failures
     *
     * Note: engine level failures (i.e. persistent engine failures) are thrown
     */
    public abstract DeleteResult delete(Delete delete) throws IOException;

    public abstract NoOpResult noOp(NoOp noOp) throws IOException;

    /**
     * Update the doc-values columns of an existing document in place, without reindexing its other fields. Only engines that support
     * the write path (i.e. {@link InternalEngine}) override this; read-only and search-only engines inherit the default rejection.
     */
    public DocValuesUpdateResult docValuesUpdate(DocValuesUpdate docValuesUpdate) throws IOException {
        throw new UnsupportedOperationException("doc values updates are not supported by " + getClass().getSimpleName());
    }

    /**
     * Base class for index and delete operation results
     * Holds result meta data (e.g. translog location, updated version)
     * for an executed write {@link Operation}
     **/
    public abstract static class Result {
        private final Operation.TYPE operationType;
        private final Result.Type resultType;
        private final long version;
        private final long term;
        private final long seqNo;
        private final Exception failure;
        private final SetOnce<Boolean> freeze = new SetOnce<>();
        private final DynamicMappingUpdate requiredMappingUpdate;
        private final String id;
        private Translog.Location translogLocation;
        private long took;

        protected Result(Operation.TYPE operationType, Exception failure, long version, long term, long seqNo, String id) {
            this.operationType = operationType;
            this.failure = Objects.requireNonNull(failure);
            this.version = version;
            this.term = term;
            this.seqNo = seqNo;
            this.requiredMappingUpdate = null;
            this.resultType = Type.FAILURE;
            this.id = id;
        }

        protected Result(Operation.TYPE operationType, long version, long term, long seqNo, String id) {
            this.operationType = operationType;
            this.version = version;
            this.seqNo = seqNo;
            this.term = term;
            this.failure = null;
            this.requiredMappingUpdate = null;
            this.resultType = Type.SUCCESS;
            this.id = id;
        }

        protected Result(Operation.TYPE operationType, DynamicMappingUpdate requiredMappingUpdate, String id) {
            this.operationType = operationType;
            this.version = Versions.NOT_FOUND;
            this.seqNo = UNASSIGNED_SEQ_NO;
            this.term = UNASSIGNED_PRIMARY_TERM;
            this.failure = null;
            this.requiredMappingUpdate = requiredMappingUpdate;
            this.resultType = Type.MAPPING_UPDATE_REQUIRED;
            this.id = id;
        }

        /** whether the operation was successful, has failed or was aborted due to a mapping update */
        public Type getResultType() {
            return resultType;
        }

        /** get the updated document version */
        public long getVersion() {
            return version;
        }

        /**
         * Get the sequence number on the primary.
         *
         * @return the sequence number
         */
        public long getSeqNo() {
            return seqNo;
        }

        public long getTerm() {
            return term;
        }

        /**
         * If the operation was aborted due to missing mappings, this method will return the mappings
         * that are required to complete the operation as serialized {@link CompressedXContent}.
         */
        public CompressedXContent getRequiredMappingUpdate() {
            return requiredMappingUpdate == null ? null : requiredMappingUpdate.source();
        }

        /**
         * If the operation was aborted due to missing mappings, this method will return the update together with the paths that it
         * registers.
         */
        public DynamicMappingUpdate getRequiredDynamicMappingUpdate() {
            return requiredMappingUpdate;
        }

        /** get the translog location after executing the operation */
        public Translog.Location getTranslogLocation() {
            return translogLocation;
        }

        /** get document failure while executing the operation {@code null} in case of no failure */
        public Exception getFailure() {
            return failure;
        }

        /** get total time in nanoseconds */
        public long getTook() {
            return took;
        }

        public Operation.TYPE getOperationType() {
            return operationType;
        }

        public String getId() {
            return id;
        }

        void setTranslogLocation(Translog.Location translogLocation) {
            if (freeze.get() == null) {
                this.translogLocation = translogLocation;
            } else {
                throw new IllegalStateException("result is already frozen");
            }
        }

        void setTook(long took) {
            if (freeze.get() == null) {
                this.took = took;
            } else {
                throw new IllegalStateException("result is already frozen");
            }
        }

        void freeze() {
            freeze.set(true);
        }

        public enum Type {
            SUCCESS,
            FAILURE,
            MAPPING_UPDATE_REQUIRED
        }
    }

    public static class IndexResult extends Result {

        private final boolean created;
        private final boolean batchAborted;

        public IndexResult(long version, long term, long seqNo, boolean created, String id) {
            super(Operation.TYPE.INDEX, version, term, seqNo, id);
            this.created = created;
            this.batchAborted = false;
        }

        /**
         * use in case of the index operation failed before getting to internal engine
         **/
        public IndexResult(Exception failure, long version, String id) {
            this(failure, version, UNASSIGNED_PRIMARY_TERM, UNASSIGNED_SEQ_NO, id);
        }

        public IndexResult(Exception failure, long version, long term, long seqNo, String id) {
            this(failure, version, term, seqNo, id, false);
        }

        private IndexResult(Exception failure, long version, long term, long seqNo, String id, boolean batchAborted) {
            super(Operation.TYPE.INDEX, failure, version, term, seqNo, id);
            this.created = false;
            this.batchAborted = batchAborted;
        }

        public IndexResult(DynamicMappingUpdate requiredMappingUpdate, String id) {
            super(Operation.TYPE.INDEX, requiredMappingUpdate, id);
            this.created = false;
            this.batchAborted = false;
        }

        /**
         * The failed result of an operation that {@link Engine#indexBatch} did not apply because planning failed for its
         * sub-batch or an earlier one while the engine stayed healthy. Nothing was consumed for it: no sequence number,
         * no Lucene or translog write. A caller that splits its request into several batches can fail the rest of the
         * request the same way instead of attempting it.
         */
        public static IndexResult batchAborted(Exception failure, long term, String id) {
            return new IndexResult(failure, Versions.MATCH_ANY, term, UNASSIGNED_SEQ_NO, id, true);
        }

        public boolean isCreated() {
            return created;
        }

        /** Whether this is a {@link #batchAborted} result. */
        public boolean isBatchAborted() {
            return batchAborted;
        }
    }

    public static class DeleteResult extends Result {

        private final boolean found;

        public DeleteResult(long version, long term, long seqNo, boolean found, String id) {
            super(Operation.TYPE.DELETE, version, term, seqNo, id);
            this.found = found;
        }

        /**
         * use in case of the delete operation failed before getting to internal engine
         **/
        public DeleteResult(Exception failure, long version, long term, String id) {
            this(failure, version, term, UNASSIGNED_SEQ_NO, false, id);
        }

        public DeleteResult(Exception failure, long version, long term, long seqNo, boolean found, String id) {
            super(Operation.TYPE.DELETE, failure, version, term, seqNo, id);
            this.found = found;
        }

        public boolean isFound() {
            return found;
        }

    }

    public static class NoOpResult extends Result {

        public NoOpResult(long term, long seqNo) {
            super(Operation.TYPE.NO_OP, 0, term, seqNo, null);
        }

        // visible for testing
        protected NoOpResult(long term, long seqNo, Exception failure) {
            super(Operation.TYPE.NO_OP, failure, 0, term, seqNo, null);
        }

    }

    /**
     * Result of an in-place doc-values update. Reports the document's version, which the update leaves unchanged.
     */
    public static class DocValuesUpdateResult extends Result {

        // Whether the update patched the live document's columns in place, as opposed to being recorded only as history (a stale replica
        // or recovery replay). Used locally to count in-place updates in indexing stats; not serialized.
        private final boolean appliedInPlace;

        public DocValuesUpdateResult(long version, long term, long seqNo, String id, boolean appliedInPlace) {
            super(Operation.TYPE.DOC_VALUES_UPDATE, version, term, seqNo, id);
            this.appliedInPlace = appliedInPlace;
        }

        public DocValuesUpdateResult(Exception failure, long version, long term, long seqNo, String id) {
            super(Operation.TYPE.DOC_VALUES_UPDATE, failure, version, term, seqNo, id);
            this.appliedInPlace = false;
        }

        public boolean appliedInPlace() {
            return appliedInPlace;
        }
    }

    protected final GetResult getFromSearcher(Get get, Engine.Searcher searcher, boolean uncachedLookup) throws EngineException {
        final boolean loadSeqNo = engineConfig.getIndexSettings().sequenceNumbersDisabled() == false;
        final DocIdAndVersion docIdAndVersion;
        try {
            if (uncachedLookup) {
                docIdAndVersion = VersionsAndSeqNoResolver.loadDocIdAndVersionUncached(searcher.getIndexReader(), get.uid(), loadSeqNo);
            } else {
                docIdAndVersion = VersionsAndSeqNoResolver.loadDocIdAndVersion(searcher.getIndexReader(), get.uid(), loadSeqNo);
            }
        } catch (Exception e) {
            Releasables.closeWhileHandlingException(searcher);
            // TODO: A better exception goes here
            throw new EngineException(shardId, "Couldn't resolve version", e);
        }

        if (docIdAndVersion != null) {
            if (get.versionType().isVersionConflictForReads(docIdAndVersion.version, get.version())) {
                Releasables.close(searcher);
                throw new VersionConflictEngineException(
                    shardId,
                    "[" + get.id() + "]",
                    get.versionType().explainConflictForReads(docIdAndVersion.version, get.version())
                );
            }
            if (get.getIfSeqNo() != SequenceNumbers.UNASSIGNED_SEQ_NO
                && (get.getIfSeqNo() != docIdAndVersion.seqNo || get.getIfPrimaryTerm() != docIdAndVersion.primaryTerm)) {
                Releasables.close(searcher);
                throw new VersionConflictEngineException(
                    shardId,
                    get.id(),
                    get.getIfSeqNo(),
                    get.getIfPrimaryTerm(),
                    docIdAndVersion.seqNo,
                    docIdAndVersion.primaryTerm
                );
            }
        }

        if (docIdAndVersion != null) {
            // don't release the searcher on this path, it is the
            // responsibility of the caller to call GetResult.release
            // an uncached lookup is requested exactly when the searcher reads an ephemeral translog reader
            return new GetResult(searcher, docIdAndVersion, uncachedLookup);
        } else {
            Releasables.close(searcher);
            return GetResult.NOT_EXISTS;
        }
    }

    /**
     * Whether the document is in the live version map or not.
     *
     * This is used in stateless so that the {@link org.elasticsearch.action.termvectors.EnsureDocsSearchableAction} can
     * judge whether a requested document needs to be refreshed to the search shards before executing the term vector
     * information API on the search shards.
     */
    public boolean isDocumentInLiveVersionMap(BytesRef uid) {
        return false;
    }

    public abstract GetResult get(
        Get get,
        MappingLookup mappingLookup,
        DocumentParser documentParser,
        SplitShardCountSummary splitShardCountSummary,
        Function<Engine.Searcher, Engine.Searcher> searcherWrapper
    );

    /**
     * Reads a document specifically in the context of performing an update operation.
     */
    public abstract GetResult getForUpdate(
        Get get,
        MappingLookup mappingLookup,
        DocumentParser documentParser,
        Function<Engine.Searcher, Engine.Searcher> searcherWrapper
    );

    /**
     * Similar to {@link Engine#get}, but it only attempts to serve the get from the translog.
     * If not found in translog, it returns null, as {@link GetResult#NOT_EXISTS} could mean deletion.
     */
    public GetResult getFromTranslog(
        Get get,
        MappingLookup mappingLookup,
        DocumentParser documentParser,
        Function<Engine.Searcher, Engine.Searcher> searcherWrapper
    ) {
        throw new UnsupportedOperationException();
    }

    // Called before a {@link Searcher} is created, to allow subclasses to perform any stats or logging operations.
    protected void onSearcherCreation(String source, SearcherScope scope) {}

    // Allows subclasses to wrap the DirectoryReader before it is used to create external Searchers
    protected DirectoryReader wrapExternalDirectoryReader(DirectoryReader reader, SplitShardCountSummary ignored) throws IOException {
        return reader;
    }

    public final SearcherSupplier acquireSearcherSupplier(
        Function<Searcher, Searcher> wrapper,
        SearcherScope scope,
        SplitShardCountSummary splitShardCountSummary
    ) throws EngineException {
        return acquireSearcherSupplier(
            wrapper,
            scope,
            r -> wrapExternalDirectoryReader(r, splitShardCountSummary),
            getReferenceManager(scope)
        );
    }

    protected SearcherSupplier acquireSearcherSupplier(
        Function<Searcher, Searcher> wrapper,
        SearcherScope scope,
        CheckedFunction<DirectoryReader, DirectoryReader, IOException> externalDirectoryReaderWrapper,
        ReferenceManager<ElasticsearchDirectoryReader> referenceManager
    ) throws EngineException {
        /* Acquire order here is store -> manager since we need
         * to make sure that the store is not closed before
         * the searcher is acquired. */
        if (store.tryIncRef() == false) {
            throw new AlreadyClosedException(shardId + " store is closed", failedEngine.get());
        }
        Releasable releasable = store::decRef;
        try {
            ElasticsearchDirectoryReader acquiredReader = referenceManager.acquire();
            final DirectoryReader maybeWrappedDirectoryReader;
            if (scope == SearcherScope.EXTERNAL) {
                maybeWrappedDirectoryReader = externalDirectoryReaderWrapper.apply(acquiredReader);
            } else {
                maybeWrappedDirectoryReader = acquiredReader;
            }
            SearcherSupplier reader = new SearcherSupplier(wrapper) {
                @Override
                public Searcher acquireSearcherInternal(String source) {
                    assert assertSearcherIsWarmedUp(source, scope);
                    onSearcherCreation(source, scope);
                    return new Searcher(
                        source,
                        maybeWrappedDirectoryReader,
                        engineConfig.getSimilarity(),
                        engineConfig.getQueryCache(),
                        engineConfig.getQueryCachingPolicy(),
                        () -> {}
                    );
                }

                @Override
                protected void doClose() {
                    try {
                        referenceManager.release(acquiredReader);
                    } catch (IOException e) {
                        throw new UncheckedIOException("failed to close", e);
                    } catch (AlreadyClosedException e) {
                        // This means there's a bug somewhere: don't suppress it
                        throw new AssertionError(e);
                    } finally {
                        store.decRef();
                    }
                }
            };
            releasable = null; // success - hand over the reference to the engine reader
            return reader;
        } catch (AlreadyClosedException ex) {
            throw ex;
        } catch (StaleRequestException ex) {
            // This is a special situation that can happen during resharding.
            // It indicates that the request is not valid rather than the operation
            // so we need to rethrow it without failing the engine.
            // It is not ideal to do this check at such a low level
            // but this is the most convenient place to do it.
            throw ex;
        } catch (Exception ex) {
            maybeFailEngine("acquire_reader", ex);
            ensureOpen(ex); // throw EngineCloseException here if we are already closed
            logger.warn("failed to acquire reader", ex);
            throw new EngineException(shardId, "failed to acquire reader", ex);
        } finally {
            Releasables.close(releasable);
        }
    }

    public final Searcher acquireSearcher(String source) throws EngineException {
        return acquireSearcher(source, SearcherScope.EXTERNAL);
    }

    public final Searcher acquireSearcher(String source, SplitShardCountSummary splitShardCountSummary) throws EngineException {
        return acquireSearcher(source, SearcherScope.EXTERNAL, splitShardCountSummary);
    }

    public Searcher acquireSearcher(String source, SearcherScope scope) throws EngineException {
        return acquireSearcher(source, scope, Function.identity());
    }

    public Searcher acquireSearcher(String source, SearcherScope scope, SplitShardCountSummary splitShardCountSummary)
        throws EngineException {
        return acquireSearcher(source, scope, splitShardCountSummary, Function.identity());
    }

    public Searcher acquireSearcher(String source, SearcherScope scope, Function<Searcher, Searcher> wrapper) throws EngineException {
        return acquireSearcher(source, scope, SplitShardCountSummary.UNSET, wrapper);
    }

    public Searcher acquireSearcher(
        String source,
        SearcherScope scope,
        SplitShardCountSummary splitShardCountSummary,
        Function<Searcher, Searcher> wrapper
    ) throws EngineException {
        SearcherSupplier releasable = null;
        try {
            SearcherSupplier reader = releasable = acquireSearcherSupplier(wrapper, scope, splitShardCountSummary);
            Searcher searcher = reader.acquireSearcher(source);
            releasable = null;
            onSearcherCreation(source, scope);
            return new Searcher(
                source,
                searcher.getDirectoryReader(),
                searcher.getSimilarity(),
                searcher.getQueryCache(),
                searcher.getQueryCachingPolicy(),
                () -> Releasables.close(searcher, reader)
            );
        } finally {
            Releasables.close(releasable);
        }
    }

    protected abstract ReferenceManager<ElasticsearchDirectoryReader> getReferenceManager(SearcherScope scope);

    /**
     * Returns whether this engine has performed a document-id lookup (resolving a document via its {@code _id} to its sequence number /
     * version, as part of an update, delete, or versioned index operation) within the last {@code recencyThreshold}.
     * <p>
     * The default implementation returns {@code false}; engines that track id lookups should override this.
     */
    public boolean hasRecentIdLookup(TimeValue recencyThreshold) {
        return false;
    }

    boolean assertSearcherIsWarmedUp(String source, SearcherScope scope) {
        return true;
    }

    public enum SearcherScope {
        EXTERNAL,
        INTERNAL
    }

    /**
     * Checks if the underlying storage sync is required.
     */
    public abstract boolean isTranslogSyncNeeded();

    /**
     * Whether search idleness may be allowed to be considered for skipping a scheduled refresh.
     */
    public boolean allowSearchIdleOptimization() {
        return true;
    }

    /**
     * Ensures that the location has been written to the underlying storage.
     */
    public abstract void asyncEnsureTranslogSynced(Translog.Location location, Consumer<Exception> listener);

    /**
     * Ensures that the global checkpoint has been persisted to the underlying storage.
     */
    public abstract void asyncEnsureGlobalCheckpointSynced(long globalCheckpoint, Consumer<Exception> listener);

    public abstract void syncTranslog() throws IOException;

    /**
     * Acquires a lock on Lucene soft-deleted documents to prevent them from being trimmed
     */
    public abstract Closeable acquireHistoryRetentionLock();

    /**
     * Counts the number of operations in the range of the given sequence numbers.
     *
     * @param source    the source of the request
     * @param fromSeqNo the start sequence number (inclusive)
     * @param toSeqNo   the end sequence number (inclusive)
     * @see #newChangesSnapshot(String, long, long, boolean, boolean, boolean, long, long)
     */
    public abstract int countChanges(String source, long fromSeqNo, long toSeqNo) throws IOException;

    /**
     * Creates a new history snapshot from Lucene for reading operations whose seqno in the requesting seqno range (both inclusive).
     * This feature requires soft-deletes enabled. If soft-deletes are disabled, this method will throw an {@link IllegalStateException}.
     */
    public abstract Translog.Snapshot newChangesSnapshot(
        String source,
        long fromSeqNo,
        long toSeqNo,
        boolean requiredFullRange,
        boolean singleConsumer,
        boolean accessStats,
        long maxChunkSize,
        long maxPreloadedSourceBytes
    ) throws IOException;

    /**
     * Checks if this engine has every operations since  {@code startingSeqNo}(inclusive) in its history (either Lucene or translog)
     */
    public abstract boolean hasCompleteOperationHistory(String reason, long startingSeqNo);

    /**
     * Gets the minimum retained sequence number for this engine.
     *
     * @return the minimum retained sequence number
     */
    public abstract long getMinRetainedSeqNo();

    public abstract TranslogStats getTranslogStats();

    /**
     * Returns the last location that the translog of this engine has written into.
     */
    public abstract Translog.Location getTranslogLastWriteLocation();

    protected final void ensureOpen(Exception suppressed) {
        if (isClosed.get()) {
            AlreadyClosedException ace = new AlreadyClosedException(shardId + " engine is closed", failedEngine.get());
            if (suppressed != null) {
                ace.addSuppressed(suppressed);
            }
            throw ace;
        }
    }

    protected final void ensureOpen() {
        ensureOpen(null);
    }

    /**
     * Get commit stats for the last commit. Engines may override this to avoid reading the last committed segment infos, as long as
     * the stats are the same as those built from {@link #getLastCommittedSegmentInfos()}.
     */
    public CommitStats commitStats() {
        return new CommitStats(getLastCommittedSegmentInfos());
    }

    /**
     * @return the max issued or seen seqNo for this Engine
     */
    public abstract long getMaxSeqNo();

    /**
     * @return the processed local checkpoint for this Engine
     */
    public abstract long getProcessedLocalCheckpoint();

    /**
     * @return the persisted local checkpoint for this Engine
     */
    public abstract long getPersistedLocalCheckpoint();

    /**
     * @return a {@link SeqNoStats} object, using local state and the supplied global checkpoint
     */
    public abstract SeqNoStats getSeqNoStats(long globalCheckpoint);

    /**
     * Returns the latest global checkpoint value that has been persisted in the underlying storage (i.e. translog's checkpoint)
     */
    public abstract long getLastSyncedGlobalCheckpoint();

    /**
     * Global stats on segments.
     */
    public SegmentsStats segmentsStats(boolean includeSegmentFileSizes, boolean includeUnloadedSegments) {
        ensureOpen();
        Set<String> segmentName = new HashSet<>();
        SegmentsStats stats = new SegmentsStats();
        try (Searcher searcher = acquireSearcher(SEGMENTS_STATS_SOURCE, SearcherScope.INTERNAL)) {
            for (LeafReaderContext ctx : searcher.getIndexReader().getContext().leaves()) {
                SegmentReader segmentReader = Lucene.segmentReader(ctx.reader());
                fillSegmentStats(segmentReader, includeSegmentFileSizes, stats);
                segmentName.add(segmentReader.getSegmentName());
            }
        }

        try (Searcher searcher = acquireSearcher(SEGMENTS_STATS_SOURCE, SearcherScope.EXTERNAL)) {
            for (LeafReaderContext ctx : searcher.getIndexReader().getContext().leaves()) {
                SegmentReader segmentReader = Lucene.segmentReader(ctx.reader());
                if (segmentName.contains(segmentReader.getSegmentName()) == false) {
                    fillSegmentStats(segmentReader, includeSegmentFileSizes, stats);
                }
            }
        }
        writerSegmentStats(stats);
        return stats;
    }

    protected void fillSegmentStats(SegmentReader segmentReader, boolean includeSegmentFileSizes, SegmentsStats stats) {
        stats.add(1);
        if (includeSegmentFileSizes) {
            stats.addFiles(getSegmentFileSizes(segmentReader));
        }
    }

    private Map<String, SegmentsStats.FileStats> getSegmentFileSizes(SegmentReader segmentReader) {
        try {
            Map<String, SegmentsStats.FileStats> files = new HashMap<>();
            final SegmentCommitInfo segmentCommitInfo = segmentReader.getSegmentInfo();
            for (String fileName : segmentCommitInfo.files()) {
                String fileExtension = IndexFileNames.getExtension(fileName);
                if (fileExtension != null) {
                    try {
                        long fileLength = segmentReader.directory().fileLength(fileName);
                        files.put(fileExtension, new SegmentsStats.FileStats(fileExtension, fileLength, 1L, fileLength, fileLength));
                    } catch (IOException ioe) {
                        logger.warn(() -> "Error when retrieving file length for [" + fileName + "]", ioe);
                    } catch (AlreadyClosedException ace) {
                        logger.warn(() -> "Error when retrieving file length for [" + fileName + "], directory is closed", ace);
                        return Map.of();
                    }
                }
            }
            return Collections.unmodifiableMap(files);
        } catch (IOException e) {
            logger.warn(
                () -> format(
                    "Error when listing files for segment reader [%s] and segment info [%s]",
                    segmentReader,
                    segmentReader.getSegmentInfo()
                ),
                e
            );
            return Map.of();
        }
    }

    protected void writerSegmentStats(SegmentsStats stats) {
        // by default we don't have a writer here... subclasses can override this
        stats.addVersionMapMemoryInBytes(0);
        stats.addIndexWriterMemoryInBytes(0);
    }

    /** How much heap is used that would be freed by a refresh. This includes both the current memory being freed and any remaining
     * memory usage that could be freed, e.g., by refreshing. Note that this may throw {@link AlreadyClosedException}. */
    public abstract long getIndexBufferRAMBytesUsed();

    final Segment[] getSegmentInfo(SegmentInfos lastCommittedSegmentInfos) {
        return getSegmentInfo(lastCommittedSegmentInfos, false, false);
    }

    final Segment[] getSegmentInfo(
        SegmentInfos lastCommittedSegmentInfos,
        boolean includeVectorFormatsInfo,
        boolean includeAutoCalibration
    ) {
        ensureOpen();
        Map<String, Segment> segments = new HashMap<>();
        // first, go over and compute the search ones...
        try (Searcher searcher = acquireSearcher("segments", SearcherScope.EXTERNAL)) {
            for (LeafReaderContext ctx : searcher.getIndexReader().getContext().leaves()) {
                fillSegmentInfo(Lucene.segmentReader(ctx.reader()), true, segments, includeVectorFormatsInfo, includeAutoCalibration);
            }
        }

        try (Searcher searcher = acquireSearcher("segments", SearcherScope.INTERNAL)) {
            for (LeafReaderContext ctx : searcher.getIndexReader().getContext().leaves()) {
                SegmentReader segmentReader = Lucene.segmentReader(ctx.reader());
                if (segments.containsKey(segmentReader.getSegmentName()) == false) {
                    fillSegmentInfo(segmentReader, false, segments, includeVectorFormatsInfo, includeAutoCalibration);
                }
            }
        }

        // now, correlate or add the committed ones...
        if (lastCommittedSegmentInfos != null) {
            for (SegmentCommitInfo info : lastCommittedSegmentInfos) {
                Segment segment = segments.get(info.info.name);
                if (segment == null) {
                    segment = new Segment(info.info.name);
                    segment.search = false;
                    segment.committed = true;
                    segment.delDocCount = info.getDelCount() + info.getSoftDelCount();
                    segment.docCount = info.info.maxDoc() - segment.delDocCount;
                    segment.version = info.info.getVersion();
                    segment.compound = info.info.getUseCompoundFile();
                    try {
                        segment.sizeInBytes = info.sizeInBytes();
                    } catch (IOException e) {
                        logger.trace(() -> "failed to get size for [" + info.info.name + "]", e);
                    }
                    segment.segmentSort = info.info.getIndexSort();
                    segment.attributes = info.info.getAttributes();
                    segments.put(info.info.name, segment);
                } else {
                    segment.committed = true;
                }
            }
        }

        Segment[] segmentsArr = segments.values().toArray(new Segment[segments.values().size()]);
        Arrays.sort(segmentsArr, Comparator.comparingLong(Segment::getGeneration));
        return segmentsArr;
    }

    private void fillSegmentInfo(
        SegmentReader segmentReader,
        boolean search,
        Map<String, Segment> segments,
        boolean includeVectorFormatsInfo,
        boolean includeAutoCalibration
    ) {
        SegmentCommitInfo info = segmentReader.getSegmentInfo();
        assert segments.containsKey(info.info.name) == false;
        Segment segment = new Segment(info.info.name);
        segment.search = search;
        segment.docCount = segmentReader.numDocs();
        segment.delDocCount = segmentReader.numDeletedDocs();
        segment.version = info.info.getVersion();
        segment.compound = info.info.getUseCompoundFile();
        try {
            segment.sizeInBytes = info.sizeInBytes();
        } catch (IOException e) {
            logger.trace(() -> "failed to get size for [" + info.info.name + "]", e);
        }
        segment.segmentSort = info.info.getIndexSort();
        segment.attributes = new HashMap<>();
        segment.attributes.putAll(info.info.getAttributes());
        Map<String, List<String>> knnFormats = null;
        if (includeVectorFormatsInfo) {
            try {
                FieldInfos fieldInfos = segmentReader.getFieldInfos();
                if (fieldInfos.hasVectorValues()) {
                    for (FieldInfo fieldInfo : fieldInfos) {
                        String name = fieldInfo.getName();
                        if (fieldInfo.hasVectorValues()) {
                            if (knnFormats == null) {
                                knnFormats = new HashMap<>();
                            }
                            String key = fieldInfo.getAttribute(PerFieldKnnVectorsFormat.PER_FIELD_FORMAT_KEY);
                            knnFormats.compute(key, (s, a) -> {
                                if (a == null) {
                                    a = new ArrayList<>();
                                }
                                a.add(name);
                                return a;
                            });
                        }
                    }
                }
            } catch (AlreadyClosedException ace) {
                // silently ignore
            }
        }
        if (knnFormats != null) {
            for (Map.Entry<String, List<String>> entry : knnFormats.entrySet()) {
                segment.attributes.put(entry.getKey(), entry.getValue().toString());
            }
        }
        try {
            FieldInfos fieldInfos = segmentReader.getFieldInfos();
            if (includeAutoCalibration && fieldInfos.hasVectorValues()) {
                List<String> vectorFieldNames = new ArrayList<>();
                for (FieldInfo fieldInfo : fieldInfos) {
                    if (fieldInfo.hasVectorValues()) {
                        vectorFieldNames.add(fieldInfo.name);
                    }
                }
                // counting vectors opens their values, which on a remote-backed directory fetches a cache region per
                // field per segment; off-heap sizes come from field metadata and are always cheap
                // this is why vector count is disabled in stateless until we can retrieve that information cheaply
                DenseVectorStats vectorStats = denseVectorStatsCache.get(segmentReader, vectorFieldNames, isStateless == false);
                for (Map.Entry<String, List<DenseVectorStats.AutoCalibrationEntry>> fieldEntry : vectorStats.calibrationStats()
                    .entrySet()) {
                    for (DenseVectorStats.AutoCalibrationEntry calibrationEntry : fieldEntry.getValue()) {
                        if (calibrationEntry.parameters == null) {
                            continue;
                        }
                        if (segment.autoCalibrationParams == null) {
                            segment.autoCalibrationParams = new HashMap<>();
                            segment.autoCalibrationVectorCounts = new HashMap<>();
                            segment.autoCalibrationSizeBytes = new HashMap<>();
                        }
                        segment.autoCalibrationParams.put(fieldEntry.getKey(), calibrationEntry.parameters);
                        segment.autoCalibrationVectorCounts.put(fieldEntry.getKey(), calibrationEntry.numberOfVectors);
                        segment.autoCalibrationSizeBytes.put(fieldEntry.getKey(), calibrationEntry.sizeInBytes);
                    }
                }
            }
        } catch (AlreadyClosedException | IOException e) {
            logger.trace(() -> "failed to get auto-calibration stats for segment [" + segmentReader.getSegmentName() + "]", e);
        }
        // TODO: add more fine grained mem stats values to per segment info here
        segments.put(info.info.name, segment);
    }

    /**
     * The list of segments in the engine.
     */
    public abstract List<Segment> segments();

    public abstract List<Segment> segments(boolean includeVectorFormatsInfo, boolean includeAutoCalibration);

    public boolean refreshNeeded() {
        if (store.tryIncRef() == false) {
            return false;
        }
        /*
          we need to inc the store here since we acquire a directory reader and that might open a file on the store.
          This violates the assumption that all files are closed when the store is closed so we need to make
          sure we increment it here.
         */
        try {
            var refManager = getReferenceManager(SearcherScope.EXTERNAL);
            var reader = refManager.acquire();
            try {
                return reader.isCurrent() == false;
            } finally {
                refManager.release(reader);
            }
        } catch (IOException e) {
            logger.error("failed to access directory reader", e);
            failEngine("failed to access directory reader", e);
            throw new EngineException(shardId, "failed to access directory reader", e);
        } finally {
            store.decRef();
        }
    }

    /**
     * Synchronously refreshes the engine for new search operations to reflect the latest
     * changes.
     */
    @Nullable
    public abstract RefreshResult refresh(String source) throws EngineException;

    /**
     * Returns a lock that {@link IndexShard#postRecovery} must acquire upfront before refreshing, or {@code null} if no extra lock is
     * needed.
     */
    @Nullable
    public Lock postRecoveryRefreshLock() {
        return null;
    }

    /**
     * An async variant of {@link Engine#refresh(String)} that may apply some rate-limiting.
     */
    public void externalRefresh(String source, ActionListener<Engine.RefreshResult> listener) {
        ActionListener.completeWith(listener, () -> {
            logger.trace("external refresh with source [{}]", source);
            return refresh(source);
        });
    }

    /**
     * Asynchronously refreshes the engine for new search operations to reflect the latest
     * changes unless another thread is already refreshing or reseting the engine concurrently.
     */
    @Nullable
    public abstract void maybeRefresh(String source, ActionListener<RefreshResult> listener) throws EngineException;

    /**
     * Called when our engine is using too much heap and should move buffered indexed/deleted documents to disk.
     */
    // NOTE: do NOT rename this to something containing flush or refresh!
    public abstract void writeIndexingBuffer() throws IOException;

    /**
     * Checks if this engine should be flushed periodically.
     * This check is mainly based on the uncommitted translog size and the translog flush threshold setting.
     */
    public abstract boolean shouldPeriodicallyFlush();

    /**
     * A Blocking helper method for calling the async flush method.
     */
    // TODO: Remove or rename for increased clarity
    public void flush(boolean force, boolean waitIfOngoing) throws EngineException {
        PlainActionFuture<FlushResult> future = new PlainActionFuture<>();
        flush(force, waitIfOngoing, future);
        future.actionGet();
    }

    /**
     * Flushes the state of the engine including the transaction log, clearing memory, and writing the
     * documents in the Lucene index to disk. This method will synchronously flush on the calling thread.
     * However, depending on engine implementation, full durability will not be guaranteed until the listener
     * is triggered.
     *
     * @param force         if <code>true</code> a lucene commit is executed even if no changes need to be committed.
     * @param waitIfOngoing if <code>true</code> this call will block until all currently running flushes have finished.
     *                      Otherwise this call will return without blocking.
     * @param listener      to notify after fully durability has been achieved. if <code>waitIfOngoing==false</code> and ongoing
     *                      request is detected, no flush will have occurred and the listener will be completed with a marker
     *                      indicating no flush and unknown generation.
     */
    public final void flush(boolean force, boolean waitIfOngoing, ActionListener<FlushResult> listener) throws EngineException {
        flush(force, waitIfOngoing, FlushResultListener.wrap(listener));
    }

    /**
     * Flushes the state of the engine, same as {@link #flush(boolean, boolean, ActionListener)}, but accepts a
     * {@link FlushResultListener} whose {@link FlushResultListener#afterFlushWithLock(long)} method is called after the flush
     * request is processed and before the flush lock is released. This callback is only invoked when the flush lock
     * was actually acquired; it is not called when the request is skipped or when the engine does not use a flush lock.
     */
    public final void flush(boolean force, boolean waitIfOngoing, FlushResultListener listener) throws EngineException {
        try (var ignored = acquireEnsureOpenRef()) {
            flushHoldingLock(force, waitIfOngoing, listener);
        }
    }

    /**
     * The actual implementation of {@link #flush(boolean, boolean, FlushResultListener)}, to be called either when holding a ref that
     * ensures the engine remains open, or holding {@code IndexShard#engineMutex} while closing the engine.
     */
    protected abstract void flushHoldingLock(boolean force, boolean waitIfOngoing, FlushResultListener listener) throws EngineException;

    /**
     * Flushes the state of the engine including the transaction log, clearing memory and persisting
     * documents in the lucene index to disk including a potentially heavy and durable fsync operation.
     * This operation is not going to block if another flush operation is currently running and won't write
     * a lucene commit if nothing needs to be committed.
     */
    public final void flush() throws EngineException {
        PlainActionFuture<FlushResult> future = new PlainActionFuture<>();
        flush(false, false, future);
        future.actionGet();
    }

    /**
     * checks and removes translog files that no longer need to be retained. See
     * {@link org.elasticsearch.index.translog.TranslogDeletionPolicy} for details
     */
    public abstract void trimUnreferencedTranslogFiles() throws EngineException;

    /**
     * Tests whether or not the translog generation should be rolled to a new generation.
     * This test is based on the size of the current generation compared to the configured generation threshold size.
     *
     * @return {@code true} if the current generation should be rolled to a new generation
     */
    public abstract boolean shouldRollTranslogGeneration();

    /**
     * Rolls the translog generation and cleans unneeded.
     */
    public abstract void rollTranslogGeneration() throws EngineException;

    /**
     * Triggers a forced merge on this engine
     */
    public abstract void forceMerge(boolean flush, int maxNumSegments, boolean onlyExpungeDeletes, String forceMergeUUID)
        throws EngineException, IOException;

    /**
     * Snapshots the most recent index and returns a handle to it. If needed will try and "commit" the
     * lucene index to make sure we have a "fresh" copy of the files to snapshot.
     *
     * @param flushFirst indicates whether the engine should flush before returning the snapshot
     */
    public abstract IndexCommitRef acquireLastIndexCommit(boolean flushFirst) throws EngineException;

    /**
     * Snapshots the most recent safe index commit from the engine.
     */
    public abstract IndexCommitRef acquireSafeIndexCommit() throws EngineException;

    /**
     * Acquires the index commit that should be included in a snapshot.
     */
    public final IndexCommitRef acquireIndexCommitForSnapshot() throws EngineException {
        return engineConfig.getSnapshotCommitSupplier().acquireIndexCommitForSnapshot(this);
    }

    /**
     * @return a summary of the contents of the current safe commit
     */
    public abstract SafeCommitInfo getSafeCommitInfo();

    /**
     * If the specified throwable contains a fatal error in the throwable graph, such a fatal error will be thrown. Callers should ensure
     * that there are no catch statements that would catch an error in the stack as the fatal error here should go uncaught and be handled
     * by the uncaught exception handler that we install during bootstrap. If the specified throwable does indeed contain a fatal error,
     * the specified message will attempt to be logged before throwing the fatal error. If the specified throwable does not contain a fatal
     * error, this method is a no-op.
     *
     * @param maybeMessage the message to maybe log
     * @param maybeFatal   the throwable that maybe contains a fatal error
     */
    @SuppressWarnings("finally")
    private void maybeDie(final String maybeMessage, final Throwable maybeFatal) {
        ExceptionsHelper.maybeError(maybeFatal).ifPresent(error -> {
            try {
                logger.error(maybeMessage, error);
            } finally {
                throw error;
            }
        });
    }

    /**
     * fail engine due to some error. the engine will also be closed.
     * The underlying store is marked corrupted iff failure is caused by index corruption
     */
    public void failEngine(String reason, @Nullable Exception failure) {
        assert Transports.assertNotTransportThread("failEngine can block on IO");
        if (failure != null) {
            maybeDie(reason, failure);
        }
        if (failEngineLock.tryLock()) {
            try {
                if (failedEngine.get() != null) {
                    logger.warn(() -> "tried to fail engine but engine is already failed. ignoring. [" + reason + "]", failure);
                    return;
                }
                // this must happen before we close IW or Translog such that we can check this state to opt out of failing the engine
                // again on any caught AlreadyClosedException
                failedEngine.set((failure != null) ? failure : new IllegalStateException(reason));
                try {
                    // we just go and close this engine - no way to recover
                    closeNoLock("engine failed on: [" + reason + "]", closedLatch);
                } finally {
                    logger.warn(() -> "failed engine [" + reason + "]", failure);
                    // we must set a failure exception, generate one if not supplied
                    // we first mark the store as corrupted before we notify any listeners
                    // this must happen first otherwise we might try to reallocate so quickly
                    // on the same node that we don't see the corrupted marker file when
                    // the shard is initializing
                    if (Lucene.isCorruptionException(failure)) {
                        if (store.tryIncRef()) {
                            try {
                                store.markStoreCorrupted(
                                    new IOException("failed engine (reason: [" + reason + "])", ExceptionsHelper.unwrapCorruption(failure))
                                );
                            } catch (IOException e) {
                                logger.warn("Couldn't mark store corrupted", e);
                            } finally {
                                store.decRef();
                            }
                        } else {
                            logger.warn(
                                () -> format("tried to mark store as corrupted but store is already closed. [%s]", reason),
                                failure
                            );
                        }
                    }
                    eventListener.onFailedEngine(reason, failure);
                }
            } catch (Exception inner) {
                if (failure != null) inner.addSuppressed(failure);
                // don't bubble up these exceptions up
                logger.warn("failEngine threw exception", inner);
            }
        } else {
            logger.debug(
                () -> format("tried to fail engine but could not acquire lock - engine should be failed by now [%s]", reason),
                failure
            );
        }
    }

    /** Check whether the engine should be failed */
    protected boolean maybeFailEngine(String source, Exception e) {
        if (Lucene.isCorruptionException(e)) {
            failEngine("corrupt file (source: [" + source + "])", e);
            return true;
        }
        return false;
    }

    public interface EventListener {
        /**
         * Called when a fatal exception occurred
         */
        default void onFailedEngine(String reason, @Nullable Exception e) {}
    }

    public abstract static class SearcherSupplier implements Releasable {
        private final Function<Searcher, Searcher> wrapper;
        private final AtomicBoolean released = new AtomicBoolean(false);

        public SearcherSupplier(Function<Searcher, Searcher> wrapper) {
            this.wrapper = wrapper;
        }

        public final Searcher acquireSearcher(String source) {
            if (released.get()) {
                throw new AlreadyClosedException("SearcherSupplier was closed");
            }
            final Searcher searcher = acquireSearcherInternal(source);
            return wrapper.apply(searcher);
        }

        @Override
        public final void close() {
            if (released.compareAndSet(false, true)) {
                doClose();
            } else {
                assert false : "SearchSupplier was released twice";
            }
        }

        protected abstract void doClose();

        protected abstract Searcher acquireSearcherInternal(String source);

        /**
         * Returns an id associated with this searcher if exists. Two searchers with the same searcher id must have
         * identical Lucene level indices (i.e., identical segments with same docs using same doc-ids).
         */
        @Nullable
        public String getSearcherId() {
            return null;
        }
    }

    public static final class Searcher extends IndexSearcher implements Releasable {
        private final String source;
        private final Closeable onClose;

        public Searcher(
            String source,
            IndexReader reader,
            Similarity similarity,
            QueryCache queryCache,
            QueryCachingPolicy queryCachingPolicy,
            Closeable onClose
        ) {
            super(reader);
            setSimilarity(similarity);
            setQueryCache(queryCache);
            setQueryCachingPolicy(queryCachingPolicy);
            this.source = source;
            this.onClose = onClose;
        }

        /**
         * The source that caused this searcher to be acquired.
         */
        public String source() {
            return source;
        }

        /**
         * Not supported.
         *
         * @deprecated Use {@link #search(Query, CollectorManager)} instead.
         */
        @Deprecated
        @Override
        public void search(Query query, Collector collector) {
            throw new UnsupportedOperationException("use search(Query, CollectorManager) instead");
        }

        public DirectoryReader getDirectoryReader() {
            if (getIndexReader() instanceof DirectoryReader) {
                return (DirectoryReader) getIndexReader();
            }
            throw new IllegalStateException("Can't use " + getIndexReader().getClass() + " as a directory reader");
        }

        @Override
        public void close() {
            try {
                onClose.close();
            } catch (IOException e) {
                throw new UncheckedIOException("failed to close", e);
            } catch (AlreadyClosedException e) {
                // This means there's a bug somewhere: don't suppress it
                throw new AssertionError(e);
            }
        }
    }

    public abstract static class Operation {

        /** type of operation (index, delete), subclasses use static types */
        public enum TYPE {
            INDEX,
            DELETE,
            NO_OP,
            DOC_VALUES_UPDATE;

            private final String lowercase;

            TYPE() {
                this.lowercase = this.toString().toLowerCase(Locale.ROOT);
            }

            public String getLowercase() {
                return lowercase;
            }
        }

        private final BytesRef uid;
        private final long version;
        private final long seqNo;
        private final long primaryTerm;
        private final VersionType versionType;
        private final Origin origin;
        private final long startTime;

        public Operation(BytesRef uid, long seqNo, long primaryTerm, long version, VersionType versionType, Origin origin, long startTime) {
            this.uid = uid;
            this.seqNo = seqNo;
            this.primaryTerm = primaryTerm;
            this.version = version;
            this.versionType = versionType;
            this.origin = origin;
            this.startTime = startTime;
        }

        public enum Origin {
            PRIMARY,
            REPLICA,
            PEER_RECOVERY,
            LOCAL_TRANSLOG_RECOVERY,
            LOCAL_RESET;

            public boolean isRecovery() {
                return this == PEER_RECOVERY || this == LOCAL_TRANSLOG_RECOVERY;
            }

            boolean isFromTranslog() {
                return this == LOCAL_TRANSLOG_RECOVERY || this == LOCAL_RESET;
            }
        }

        public Origin origin() {
            return this.origin;
        }

        public BytesRef uid() {
            return this.uid;
        }

        public long version() {
            return this.version;
        }

        public long seqNo() {
            return seqNo;
        }

        public long primaryTerm() {
            return primaryTerm;
        }

        public abstract int estimatedSizeInBytes();

        public VersionType versionType() {
            return this.versionType;
        }

        /**
         * Returns operation start time in nanoseconds.
         */
        public long startTime() {
            return this.startTime;
        }

        abstract String id();

        public abstract TYPE operationType();
    }

    public static class Index extends Operation {

        private final ParsedDocument doc;
        private final long autoGeneratedIdTimestamp;
        private final boolean isRetry;
        private final long ifSeqNo;
        private final long ifPrimaryTerm;

        public Index(
            BytesRef uid,
            ParsedDocument doc,
            long seqNo,
            long primaryTerm,
            long version,
            VersionType versionType,
            Origin origin,
            long startTime,
            long autoGeneratedIdTimestamp,
            boolean isRetry,
            long ifSeqNo,
            long ifPrimaryTerm
        ) {
            super(uid, seqNo, primaryTerm, version, versionType, origin, startTime);
            assert (origin == Origin.PRIMARY) == (versionType != null) : "invalid version_type=" + versionType + " for origin=" + origin;
            assert ifPrimaryTerm >= 0 : "ifPrimaryTerm [" + ifPrimaryTerm + "] must be non negative";
            assert ifSeqNo == UNASSIGNED_SEQ_NO || ifSeqNo >= 0 : "ifSeqNo [" + ifSeqNo + "] must be non negative or unset";
            assert (origin == Origin.PRIMARY) || (ifSeqNo == UNASSIGNED_SEQ_NO && ifPrimaryTerm == UNASSIGNED_PRIMARY_TERM)
                : "cas operations are only allowed if origin is primary. get [" + origin + "]";
            this.doc = doc;
            this.isRetry = isRetry;
            this.autoGeneratedIdTimestamp = autoGeneratedIdTimestamp;
            this.ifSeqNo = ifSeqNo;
            this.ifPrimaryTerm = ifPrimaryTerm;
        }

        public Index(BytesRef uid, long primaryTerm, ParsedDocument doc) {
            this(uid, primaryTerm, doc, Versions.MATCH_ANY);
        } // TEST ONLY

        Index(BytesRef uid, long primaryTerm, ParsedDocument doc, long version) {
            this(
                uid,
                doc,
                UNASSIGNED_SEQ_NO,
                primaryTerm,
                version,
                VersionType.INTERNAL,
                Origin.PRIMARY,
                System.nanoTime(),
                -1,
                false,
                UNASSIGNED_SEQ_NO,
                0
            );
        } // TEST ONLY

        public ParsedDocument parsedDoc() {
            return this.doc;
        }

        @Override
        public String id() {
            return this.doc.id();
        }

        @Override
        public TYPE operationType() {
            return TYPE.INDEX;
        }

        public String routing() {
            return this.doc.routing();
        }

        public List<LuceneDocument> docs() {
            return this.doc.docs();
        }

        public DocumentSource source() {
            return this.doc.source();
        }

        @Override
        public int estimatedSizeInBytes() {
            return (id().length() * 2) + source().estimatedSizeInBytes() + 12;
        }

        /**
         * Returns a positive timestamp if the ID of this document is auto-generated by elasticsearch.
         * if this property is non-negative indexing code might optimize the addition of this document
         * due to it's append only nature.
         */
        public long getAutoGeneratedIdTimestamp() {
            return autoGeneratedIdTimestamp;
        }

        /**
         * Returns <code>true</code> if this index requests has been retried on the coordinating node and can therefor be delivered
         * multiple times. Note: this might also be set to true if an equivalent event occurred like the replay of the transaction log
         */
        public boolean isRetry() {
            return isRetry;
        }

        public long getIfSeqNo() {
            return ifSeqNo;
        }

        public long getIfPrimaryTerm() {
            return ifPrimaryTerm;
        }
    }

    public static class Delete extends Operation {

        private final String id;
        private final long ifSeqNo;
        private final long ifPrimaryTerm;

        public Delete(
            String id,
            BytesRef uid,
            long seqNo,
            long primaryTerm,
            long version,
            VersionType versionType,
            Origin origin,
            long startTime,
            long ifSeqNo,
            long ifPrimaryTerm
        ) {
            super(uid, seqNo, primaryTerm, version, versionType, origin, startTime);
            assert (origin == Origin.PRIMARY) == (versionType != null) : "invalid version_type=" + versionType + " for origin=" + origin;
            assert ifPrimaryTerm >= 0 : "ifPrimaryTerm [" + ifPrimaryTerm + "] must be non negative";
            assert ifSeqNo == UNASSIGNED_SEQ_NO || ifSeqNo >= 0 : "ifSeqNo [" + ifSeqNo + "] must be non negative or unset";
            assert (origin == Origin.PRIMARY) || (ifSeqNo == UNASSIGNED_SEQ_NO && ifPrimaryTerm == UNASSIGNED_PRIMARY_TERM)
                : "cas operations are only allowed if origin is primary. get [" + origin + "]";
            this.id = Objects.requireNonNull(id);
            this.ifSeqNo = ifSeqNo;
            this.ifPrimaryTerm = ifPrimaryTerm;
        }

        public Delete(String id, BytesRef uid, long primaryTerm) {
            this(
                id,
                uid,
                UNASSIGNED_SEQ_NO,
                primaryTerm,
                Versions.MATCH_ANY,
                VersionType.INTERNAL,
                Origin.PRIMARY,
                System.nanoTime(),
                UNASSIGNED_SEQ_NO,
                0
            );
        }

        @Override
        public String id() {
            return this.id;
        }

        @Override
        public TYPE operationType() {
            return TYPE.DELETE;
        }

        @Override
        public int estimatedSizeInBytes() {
            return uid().length * 2 + 20;
        }

        public long getIfSeqNo() {
            return ifSeqNo;
        }

        public long getIfPrimaryTerm() {
            return ifPrimaryTerm;
        }
    }

    public static class NoOp extends Operation {

        private final String reason;

        public String reason() {
            return reason;
        }

        public NoOp(final long seqNo, final long primaryTerm, final Origin origin, final long startTime, final String reason) {
            super(null, seqNo, primaryTerm, Versions.NOT_FOUND, null, origin, startTime);
            this.reason = reason;
        }

        @Override
        public BytesRef uid() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long version() {
            throw new UnsupportedOperationException();
        }

        @Override
        public VersionType versionType() {
            throw new UnsupportedOperationException();
        }

        @Override
        String id() {
            throw new UnsupportedOperationException();
        }

        @Override
        public TYPE operationType() {
            return TYPE.NO_OP;
        }

        @Override
        public int estimatedSizeInBytes() {
            return 2 * reason.length() + 2 * Long.BYTES;
        }

    }

    /**
     * An in-place update of the doc-values columns named in {@link #updates()} for the document identified by {@link #uid()}. All the
     * document's other fields are left untouched. See {@code doc_values.updatable}.
     */
    public static class DocValuesUpdate extends Operation {

        private final String id;
        private final List<Translog.DocValuesUpdate.FieldUpdate> updates;
        private final long ifSeqNo;
        private final long ifPrimaryTerm;

        /**
         * For operations with no base identity (e.g. sequence-number-disabled indices), where the apply-time safety check does not apply.
         */
        public DocValuesUpdate(
            String id,
            BytesRef uid,
            long seqNo,
            long primaryTerm,
            long version,
            VersionType versionType,
            Origin origin,
            long startTime,
            List<Translog.DocValuesUpdate.FieldUpdate> updates
        ) {
            this(
                id,
                uid,
                seqNo,
                primaryTerm,
                version,
                versionType,
                origin,
                startTime,
                updates,
                SequenceNumbers.UNASSIGNED_SEQ_NO,
                SequenceNumbers.UNASSIGNED_PRIMARY_TERM
            );
        }

        public DocValuesUpdate(
            String id,
            BytesRef uid,
            long seqNo,
            long primaryTerm,
            long version,
            VersionType versionType,
            Origin origin,
            long startTime,
            List<Translog.DocValuesUpdate.FieldUpdate> updates,
            long ifSeqNo,
            long ifPrimaryTerm
        ) {
            super(uid, seqNo, primaryTerm, version, versionType, origin, startTime);
            this.id = id;
            this.updates = List.copyOf(updates);
            this.ifSeqNo = ifSeqNo;
            this.ifPrimaryTerm = ifPrimaryTerm;
        }

        @Override
        public String id() {
            return id;
        }

        public List<Translog.DocValuesUpdate.FieldUpdate> updates() {
            return updates;
        }

        /**
         * The base version the delta was computed against, captured when the update was prepared. On the primary it is the
         * optimistic-concurrency precondition; on a replica, recovery or CCR-follower operation it gates the in-place apply, which only
         * happens while the live document still carries this identity. {@link SequenceNumbers#UNASSIGNED_SEQ_NO} when there is no base
         * identity, e.g. on sequence-number-disabled indices.
         */
        public long getIfSeqNo() {
            return ifSeqNo;
        }

        public long getIfPrimaryTerm() {
            return ifPrimaryTerm;
        }

        @Override
        public TYPE operationType() {
            return TYPE.DOC_VALUES_UPDATE;
        }

        @Override
        public int estimatedSizeInBytes() {
            int size = uid().length + (5 * Long.BYTES); // seq_no, primary_term, version, ifSeqNo, ifPrimaryTerm
            for (Translog.DocValuesUpdate.FieldUpdate update : updates) {
                size += 2 * update.field().length() + switch (update) {
                    case Translog.DocValuesUpdate.NumericFieldUpdate n -> Long.BYTES;
                    case Translog.DocValuesUpdate.BinaryFieldUpdate b -> b.value().length;
                };
            }
            return size;
        }
    }

    public static class Get {
        private final boolean realtime;
        private final Uid uid;
        private final boolean readFromTranslog;
        private long version = Versions.MATCH_ANY;
        private VersionType versionType = VersionType.INTERNAL;
        private long ifSeqNo = UNASSIGNED_SEQ_NO;
        private long ifPrimaryTerm = UNASSIGNED_PRIMARY_TERM;

        /** Convenience for a plain (non-sliced) document; the uid is {@link Uid#of(String)}. */
        public Get(boolean realtime, boolean readFromTranslog, String id) {
            this(realtime, readFromTranslog, Uid.of(id));
        }

        public Get(boolean realtime, boolean readFromTranslog, Uid uid) {
            this.realtime = realtime;
            this.uid = uid;
            this.readFromTranslog = readFromTranslog;
        }

        public boolean realtime() {
            return this.realtime;
        }

        public String id() {
            return uid.id();
        }

        public BytesRef uid() {
            return uid.term();
        }

        public long version() {
            return version;
        }

        public Get version(long version) {
            this.version = version;
            return this;
        }

        public VersionType versionType() {
            return versionType;
        }

        public Get versionType(VersionType versionType) {
            this.versionType = versionType;
            return this;
        }

        public boolean isReadFromTranslog() {
            return readFromTranslog;
        }

        public Get setIfSeqNo(long seqNo) {
            this.ifSeqNo = seqNo;
            return this;
        }

        public long getIfSeqNo() {
            return ifSeqNo;
        }

        public Get setIfPrimaryTerm(long primaryTerm) {
            this.ifPrimaryTerm = primaryTerm;
            return this;
        }

        public long getIfPrimaryTerm() {
            return ifPrimaryTerm;
        }

    }

    public static class GetResult implements Releasable {
        private final boolean exists;
        private final long version;
        private final DocIdAndVersion docIdAndVersion;
        private final Engine.Searcher searcher;
        private final boolean fromTranslog;

        public static final GetResult NOT_EXISTS = new GetResult(false, Versions.NOT_FOUND, null, null, false);

        private GetResult(boolean exists, long version, DocIdAndVersion docIdAndVersion, Engine.Searcher searcher, boolean fromTranslog) {
            this.exists = exists;
            this.version = version;
            this.docIdAndVersion = docIdAndVersion;
            this.searcher = searcher;
            this.fromTranslog = fromTranslog;
        }

        public GetResult(Engine.Searcher searcher, DocIdAndVersion docIdAndVersion, boolean fromTranslog) {
            this(true, docIdAndVersion.version, docIdAndVersion, searcher, fromTranslog);
        }

        /**
         * Whether the document was served from an ephemeral, single-use in-memory translog reader rather than an
         * index reader, in which case holding onto this result pins that reader and the document source it wraps.
         * Note that a get consulting the translog may still be served from the index (reporting {@code false}) when
         * the operation's translog location is unknown.
         */
        public boolean isFromTranslog() {
            return fromTranslog;
        }

        public boolean exists() {
            return exists;
        }

        public long version() {
            return this.version;
        }

        public Engine.Searcher searcher() {
            return this.searcher;
        }

        public DocIdAndVersion docIdAndVersion() {
            return docIdAndVersion;
        }

        @Override
        public void close() {
            Releasables.close(searcher);
        }
    }

    /**
     * Closes the engine without acquiring any refs or locks. The caller should either have changed {@link #isClosing} from {@code false} to
     * {@code true} or else must hold the {@link #failEngineLock}. The implementation must decrement the supplied latch when done.
     */
    protected abstract void closeNoLock(String reason, CountDownLatch closedLatch);

    protected final boolean isDrainedForClose() {
        return ensureOpenRefs.hasReferences() == false;
    }

    protected final boolean isClosing() {
        return isClosing.get();
    }

    protected final Releasable acquireEnsureOpenRef() {
        if (isClosing() || ensureOpenRefs.tryIncRef() == false) {
            ensureOpen(); // throws "engine is closed" exception if we're actually closed, otherwise ...
            throw new AlreadyClosedException(shardId + " engine is closing", failedEngine.get());
        }
        return Releasables.assertOnce(releaseEnsureOpenRef);
    }

    /**
     * When called for the first time, puts the engine into a closing state in which further calls to {@link #acquireEnsureOpenRef()} will
     * fail with an {@link AlreadyClosedException} and waits for all outstanding ensure-open refs to be released, before returning {@code
     * true}. If called again, returns {@code false} without waiting.
     *
     * @return a flag indicating whether this was the first call or not.
     */
    private boolean drainForClose() {
        if (isClosing.compareAndSet(false, true) == false) {
            logger.trace("drainForClose(): already closing");
            return false;
        }

        logger.debug("drainForClose(): draining ops");
        releaseEnsureOpenRef.close();
        final var future = new UnsafePlainActionFuture<Void>(ThreadPool.Names.GENERIC) {
            @Override
            protected boolean blockingAllowed() {
                // TODO remove this blocking, or at least do it elsewhere, see https://github.com/elastic/elasticsearch/issues/89821
                return Thread.currentThread().getName().contains(ClusterApplierService.CLUSTER_UPDATE_THREAD_NAME)
                    || super.blockingAllowed();
            }
        };
        drainOnCloseListener.addListener(future);
        try {
            future.get();
            return true;
        } catch (ExecutionException e) {
            logger.error("failure while draining operations on close", e);
            assert false : e;
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("interrupted while draining operations on close");
            throw new IllegalStateException(e);
        }
    }

    /**
     * Flush the engine (committing segments to disk and truncating the translog) and close it.
     */
    public void flushAndClose() throws IOException {
        logger.trace("flushAndClose() maybe draining ops");
        if (isClosed.get() == false && drainForClose()) {
            logger.trace("flushAndClose drained ops");
            try {
                logger.debug("flushing shard on close - this might take some time to sync files to disk");
                try {
                    // TODO: We are not waiting for full durability here atm because we are on the cluster state update thread
                    flushHoldingLock(false, false, FlushResultListener.NOOP);
                } catch (AlreadyClosedException ex) {
                    logger.debug("engine already closed - skipping flushAndClose");
                }
            } finally {
                closeNoLock("flushAndClose", closedLatch);
            }
        }
        awaitPendingClose();
    }

    @Override
    public void close() throws IOException {
        logger.debug("close() maybe draining ops");
        if (isClosed.get() == false && drainForClose()) {
            logger.debug("close drained ops");
            closeNoLock("api", closedLatch);
        }
        awaitPendingClose();
    }

    protected final void awaitPendingClose() {
        try {
            closedLatch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public static class IndexCommitRef implements Closeable {
        private final AtomicBoolean closed = new AtomicBoolean();
        private final CheckedRunnable<IOException> onClose;
        private final IndexCommit indexCommit;

        public IndexCommitRef(IndexCommit indexCommit, CheckedRunnable<IOException> onClose) {
            this.indexCommit = indexCommit;
            this.onClose = onClose;
        }

        @Override
        public void close() throws IOException {
            if (closed.compareAndSet(false, true)) {
                onClose.run();
            }
        }

        public IndexCommit getIndexCommit() {
            return indexCommit;
        }
    }

    public void onSettingsChanged() {

    }

    /**
     * Returns the timestamp of the last write in nanoseconds.
     * Note: this time might not be absolutely accurate since the {@link Operation#startTime()} is used which might be
     * slightly inaccurate.
     *
     * @see System#nanoTime()
     * @see Operation#startTime()
     */
    public long getLastWriteNanos() {
        return this.lastWriteNanos;
    }

    /**
     * Called for each new opened engine reader to warm new segments
     *
     * @see EngineConfig#getWarmer()
     */
    public interface Warmer {
        /**
         * Called once a new top-level reader is opened.
         */
        void warm(ElasticsearchDirectoryReader reader);
    }

    /**
     * Request that this engine throttle incoming indexing requests to one thread.
     * Must be matched by a later call to {@link #deactivateThrottling()}.
     */
    public abstract void activateThrottling();

    /**
     * Reverses a previous {@link #activateThrottling} call.
     */
    public abstract void deactivateThrottling();

    /**
     * If indexing is throttled to the point where it is paused completely,
     * another task trying to get indexing permits might want to pause throttling
     * by letting one thread pass at a time so that it does not get starved.
     */
    public abstract void suspendThrottling();

    /**
     * Reverses a previous {@link #suspendThrottling} call.
     */
    public abstract void resumeThrottling();

    /**
     * This method replays translog to restore the Lucene index which might be reverted previously.
     * This ensures that all acknowledged writes are restored correctly when this engine is promoted.
     *
     * @return the number of translog operations have been recovered
     */
    public abstract int restoreLocalHistoryFromTranslog(TranslogRecoveryRunner translogRecoveryRunner) throws IOException;

    /**
     * Returns the decorator to use for parsing documents that are indexed by this engine. Engines that meter documents as they are
     * indexed can override this to record size information, this includes operations that are replayed from the translog.
     */
    public XContentMeteringParserDecorator newMeteringParserDecorator() {
        return XContentMeteringParserDecorator.NOOP;
    }

    /**
     * Called once per columnar batch chunk before its columns are frozen, see
     * {@link org.elasticsearch.plugins.internal.DocumentSizeReporter#onBatchParsingCompleted}. Engines that meter documents override this
     * to hand the chunk to their reporter.
     */
    public void onBatchParsingCompleted(BatchMappingContext context) {}

    /**
     * Fills up the local checkpoints history with no-ops until the local checkpoint
     * and the max seen sequence ID are identical.
     * @param primaryTerm the shards primary term this engine was created for
     * @return the number of no-ops added
     */
    public abstract int fillSeqNoGaps(long primaryTerm) throws IOException;

    /**
     * Performs recovery from the transaction log up to {@code recoverUpToSeqNo} (inclusive).
     * This operation will close the engine if the recovery fails. Use EngineTestCase#recoverFromTranslog for test usages
     *
     * @param translogRecoveryRunner the translog recovery runner
     * @param recoverUpToSeqNo       the upper bound, inclusive, of sequence number to be recovered
     */
    // TODO make all the production usages fully async
    public final void recoverFromTranslog(TranslogRecoveryRunner translogRecoveryRunner, long recoverUpToSeqNo) throws IOException {
        final var future = new PlainActionFuture<Void>();
        recoverFromTranslog(translogRecoveryRunner, recoverUpToSeqNo, future);
        try {
            future.get();
        } catch (ExecutionException e) {
            // This is a (temporary) adapter between the older synchronous (blocking) code and the newer (async) API. Callers expect
            // exceptions to be thrown directly, but Future#get adds an ExecutionException wrapper which we must remove to preserve the
            // expected exception semantics.
            if (e.getCause() instanceof IOException ioException) {
                throw ioException;
            } else if (e.getCause() instanceof RuntimeException runtimeException) {
                throw runtimeException;
            } else {
                // the old code was "throws IOException" so we shouldn't see any other exception types here
                logger.error("checked non-IOException unexpectedly thrown", e);
                assert false : e;
                throw new UncategorizedExecutionException("recoverFromTranslog", e);
            }
        } catch (InterruptedException e) {
            // We don't really use interrupts in this area so this is somewhat unexpected (unless perhaps we're shutting down), just treat
            // it like any other exception.
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    /**
     * Performs recovery from the transaction log up to {@code recoverUpToSeqNo} (inclusive).
     * This operation will close the engine if the recovery fails.
     *
     * @param translogRecoveryRunner the translog recovery runner
     * @param recoverUpToSeqNo       the upper bound, inclusive, of sequence number to be recovered
     * @param listener               listener notified on completion of the recovery, whether successful or otherwise
     */
    public abstract void recoverFromTranslog(
        TranslogRecoveryRunner translogRecoveryRunner,
        long recoverUpToSeqNo,
        ActionListener<Void> listener
    );

    /**
     * Do not replay translog operations, but make the engine be ready.
     */
    public abstract void skipTranslogRecovery();

    /**
     * Tries to prune buffered deletes from the version map.
     */
    public abstract void maybePruneDeletes();

    /**
     * Returns the maximum auto_id_timestamp of all append-only index requests have been processed by this engine
     * or the auto_id_timestamp received from its primary shard via {@link #updateMaxUnsafeAutoIdTimestamp(long)}.
     * Notes this method returns the auto_id_timestamp of all append-only requests, not max_unsafe_auto_id_timestamp.
     */
    public long getMaxSeenAutoIdTimestamp() {
        return IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP;
    }

    /**
     * Forces this engine to advance its max_unsafe_auto_id_timestamp marker to at least the given timestamp.
     * The engine will disable optimization for all append-only whose timestamp at most {@code newTimestamp}.
     */
    public abstract void updateMaxUnsafeAutoIdTimestamp(long newTimestamp);

    @FunctionalInterface
    public interface TranslogRecoveryRunner {
        int run(Engine engine, Translog.Snapshot snapshot) throws IOException;
    }

    /**
     * Returns the maximum sequence number of either update or delete operations have been processed in this engine
     * or the sequence number from {@link #advanceMaxSeqNoOfUpdatesOrDeletes(long)}. An index request is considered
     * as an update operation if it overwrites the existing documents in Lucene index with the same document id.
     * <p>
     * A note on the optimization using max_seq_no_of_updates_or_deletes:
     * For each operation O, the key invariants are:
     * <ol>
     *     <li> I1: There is no operation on docID(O) with seqno that is {@literal > MSU(O) and < seqno(O)} </li>
     *     <li> I2: If {@literal MSU(O) < seqno(O)} then docID(O) did not exist when O was applied; more precisely, if there is any O'
     *              with {@literal seqno(O') < seqno(O) and docID(O') = docID(O)} then the one with the greatest seqno is a delete.</li>
     * </ol>
     * <p>
     * When a receiving shard (either a replica or a follower) receives an operation O, it first ensures {@literal MSU >= MSU(O)}
     * and then compares its MSU to its local checkpoint (LCP). The check {@literal MSU > LCP} rules out an add in both of these
     * cases involving another operation O' on the same document:
     * <ul>
     *     <li>O' is earlier than O and is still unprocessed. I1 applied to O gives {@literal MSU(O) >= seqNo(O')}, so
     *         {@literal MSU >= MSU(O) >= seqNo(O') > LCP}.</li>
     *     <li>O' is later than O and was processed before O. I1 applied to O' gives {@literal MSU(O') >= seqNo(O)}. Processing O' ensured
     *         {@literal MSU >= MSU(O')}, and O is still unprocessed, so {@literal MSU >= MSU(O') >= seqNo(O) > LCP}.</li>
     * </ul>
     * <p>
     * However, if {@literal MSU <= LCP} then there is no gap: we have processed every {@literal operation <= LCP}, and no operation O'
     * with {@literal seqno(O') > LCP and seqno(O') < seqno(O) also has docID(O') = docID(O)}, because such an operation would have
     * {@literal seqno(O') > LCP >= MSU >= MSU(O)} which contradicts the first invariant. Furthermore in this case we immediately know
     * that docID(O) has been deleted (or never existed) without needing to check Lucene for the following reason. If there's no earlier
     * operation on docID(O) then this is clear, so suppose instead that the preceding operation on docID(O) is O':
     * 1. The first invariant above tells us that {@literal seqno(O') <= MSU(O) <= LCP} so we have already applied O' to Lucene.
     * 2. Also {@literal MSU(O) <= MSU <= LCP < seqno(O)} (we discard O if {@literal seqno(O) <= LCP}) so the second invariant applies,
     *    meaning that the O' was a delete.
     * <p>
     * Therefore, if {@literal MSU <= LCP < seqno(O)} we know that O can safely be optimized with and added to lucene with addDocument.
     * Moreover, operations that are optimized using the MSU optimization must not be processed twice as this will create duplicates
     * in Lucene. To avoid this we check the local checkpoint tracker to see if an operation was already processed.
     *
     * @see #advanceMaxSeqNoOfUpdatesOrDeletes(long)
     */
    public abstract long getMaxSeqNoOfUpdatesOrDeletes();

    /**
     * A replica shard receives a new max_seq_no_of_updates from its primary shard, then calls this method
     * to advance this marker to at least the given sequence number.
     */
    public abstract void advanceMaxSeqNoOfUpdatesOrDeletes(long maxSeqNoOfUpdatesOnPrimary);

    /**
     * @return a {@link ShardLongFieldRange} containing the min and max raw values of the given field for this shard if the engine
     * guarantees these values never to change, or {@link ShardLongFieldRange#EMPTY} if this field is empty, or
     * {@link ShardLongFieldRange#UNKNOWN} if this field's value range may change in future.
     */
    public abstract ShardLongFieldRange getRawFieldRange(String field) throws IOException;

    public final EngineConfig getEngineConfig() {
        return engineConfig;
    }

    public static SeqNoStats buildSeqNoStats(EngineConfig config, SegmentInfos infos) {
        final SequenceNumbers.CommitInfo seqNoStats = SequenceNumbers.loadSeqNoInfoFromLuceneCommit(infos.userData.entrySet());
        long maxSeqNo = seqNoStats.maxSeqNo();
        long localCheckpoint = seqNoStats.localCheckpoint();
        return new SeqNoStats(maxSeqNo, localCheckpoint, config.getGlobalCheckpointSupplier().getAsLong());
    }

    /**
     * Allows registering a listener for when the index shard is on a segment generation >= minGeneration.
     *
     * @deprecated use {@link #addPrimaryTermAndGenerationListener(long, long, ActionListener)} instead.
     */
    @Deprecated
    public void addSegmentGenerationListener(long minGeneration, ActionListener<Long> listener) {
        addPrimaryTermAndGenerationListener(UNKNOWN_PRIMARY_TERM, minGeneration, listener);
    }

    /**
     * Allows registering a listener for when the index shard is on a primary term >= minPrimaryTerm
     * and a segment generation >= minGeneration.
     */
    public void addPrimaryTermAndGenerationListener(long minPrimaryTerm, long minGeneration, ActionListener<Long> listener) {
        throw new UnsupportedOperationException();
    }

    public void addFlushListener(Translog.Location location, ActionListener<Long> listener) {
        listener.onFailure(new UnsupportedOperationException("Engine type " + this.getClass() + " does not support flush listeners."));
    }

    /**
     * Captures the result of a refresh operation on the index shard.
     * <p>
     * <code>refreshed</code> is true if a refresh happened. If refreshed, <code>generation</code>
     * contains the generation of the index commit that the reader has opened upon refresh.
     */
    public record RefreshResult(boolean refreshed, long primaryTerm, long generation) {

        public static final long UNKNOWN_GENERATION = -1L;
        public static final RefreshResult NO_REFRESH = new RefreshResult(false);

        public RefreshResult(boolean refreshed) {
            this(refreshed, UNKNOWN_PRIMARY_TERM, UNKNOWN_GENERATION);
        }
    }

    /**
     * The result of a {@link FlushRequest}.
     *
     * @param skippedDueToCollision signifies whether the flush request was skipped due to a collision detected. Specifically it is
     *                              <code>true</code> if <code>waitIfOngoing==false</code> and an ongoing request is detected, which means
     *                              the flush request was skipped, else it is <code>false</code>, which means there was no collision and
     *                              the flush request was processed (even if in the end it did not actually flush anything).
     * @param generation            the generation of the index commit of the flush. may be {@link FlushResult#UNKNOWN_GENERATION} if
     *                              unknown, e.g., if the flush was skipped or not performed ultimately.
     */
    public record FlushResult(boolean skippedDueToCollision, long generation) {

        public static final long UNKNOWN_GENERATION = -1L;
        public static final FlushResult FLUSH_REQUEST_SKIPPED_DUE_TO_COLLISION = new FlushResult(true, UNKNOWN_GENERATION);
        public static final FlushResult FLUSH_REQUEST_PROCESSED_AND_NOT_PERFORMED = new FlushResult(false, UNKNOWN_GENERATION);
    }

    /**
     * An {@link ActionListener} for flush operations that provides a callback to execute while the flush lock is still held.
     * This allows callers to perform operations such as acquiring an index commit that is guaranteed to be the one created
     * by the flush.
     */
    public interface FlushResultListener extends ActionListener<FlushResult> {

        FlushResultListener NOOP = new FlushResultListener() {
            @Override
            public void onResponse(FlushResult result) {}

            @Override
            public void onFailure(Exception e) {}

            @Override
            public String toString() {
                return "NoopFlushResultListener";
            }
        };

        /**
         * Called while the flush lock is still held, after the flush request has been processed. It is invoked regardless
         * of whether a new commit was actually created, with the generation of the last committed segment infos. It is
         * <b>NOT</b> called when the flush lock was never acquired, e.g. the request was skipped due to not waiting
         * for the lock (i.e. {@code waitIfOngoing==false}) or if the engine does not use a flush lock at all.
         *
         * @param generation the segment generation of the latest committed segment infos
         */
        default void afterFlushWithLock(long generation) {}

        static FlushResultListener wrap(ActionListener<FlushResult> delegate) {
            return wrap(delegate, NOOP::afterFlushWithLock);
        }

        /**
         * Wraps a plain {@link ActionListener} into a {@link FlushResultListener} with the given callback
         * for {@link #afterFlushWithLock(long)}.
         */
        static FlushResultListener wrap(ActionListener<FlushResult> delegate, LongConsumer afterFlushWithLock) {
            return new FlushResultListener() {
                @Override
                public void afterFlushWithLock(long generation) {
                    afterFlushWithLock.accept(generation);
                }

                @Override
                public void onResponse(FlushResult result) {
                    delegate.onResponse(result);
                }

                @Override
                public void onFailure(Exception e) {
                    delegate.onFailure(e);
                }
            };
        }
    }

    /**
     * Ensures the engine is in a state that it can be closed by a call to {@link IndexShard#resetEngine(Consumer<Engine>)}.
     *
     * In general, resetting the engine should be done with care, to consider any
     * in-progress operations and listeners (e.g., primary term and generation listeners).
     * At the moment, this is implemented in serverless for a special case that ensures the engine is prepared for reset.
     */
    public void prepareForEngineReset() throws IOException {
        throw new UnsupportedOperationException("does not support engine reset");
    }

    public long getLastUnsafeSegmentGenerationForGets() {
        throw new UnsupportedOperationException("Doesn't support getting the latest segment generation");
    }

    protected static <R extends ReferenceManager<ElasticsearchDirectoryReader>> R wrapForAssertions(
        R referenceManager,
        EngineConfig engineConfig
    ) {
        if (Assertions.ENABLED) {
            referenceManager.addListener(new AssertRefreshListenerHoldsEngineLock(engineConfig.getEngineResetLock()));
        }
        return referenceManager;
    }

    protected static List<ReferenceManager.RefreshListener> wrapForAssertions(
        List<ReferenceManager.RefreshListener> listeners,
        EngineConfig engineConfig
    ) {
        if (Assertions.ENABLED) {
            final var wrapped = new ArrayList<ReferenceManager.RefreshListener>(listeners.size() + 1);
            wrapped.add(new AssertRefreshListenerHoldsEngineLock(engineConfig.getEngineResetLock()));
            wrapped.addAll(listeners);
            return Collections.unmodifiableList(wrapped);
        }
        return listeners;
    }

    /**
     * RefreshListener that asserts that the engine reset lock (read or write) is held by the thread refreshing the reference.
     */
    private static class AssertRefreshListenerHoldsEngineLock implements ReferenceManager.RefreshListener {

        private final EngineResetLock engineLock;

        private AssertRefreshListenerHoldsEngineLock(EngineResetLock engineLock) {
            this.engineLock = Objects.requireNonNull(engineLock);
        }

        @Override
        public void beforeRefresh() throws IOException {
            assert engineLock.isReadLockedByCurrentThread() || engineLock.isWriteLockedByCurrentThread() : Thread.currentThread();
        }

        @Override
        public void afterRefresh(boolean didRefresh) throws IOException {
            assert engineLock.isReadLockedByCurrentThread() || engineLock.isWriteLockedByCurrentThread() : Thread.currentThread();
        }
    }
}
