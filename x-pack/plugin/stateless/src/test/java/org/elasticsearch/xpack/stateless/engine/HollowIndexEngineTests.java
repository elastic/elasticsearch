/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine;

import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.search.ReferenceManager;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.engine.CommitStats;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.engine.MergeMetrics;
import org.elasticsearch.index.engine.SegmentsStats;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.seqno.RetentionLeases;
import org.elasticsearch.index.seqno.SeqNoStats;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.DocsStats;
import org.elasticsearch.index.shard.EngineResetLock;
import org.elasticsearch.index.shard.ShardFieldStats;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.plugins.internal.DocumentParsingProvider;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.commits.HollowIndexEngineDeletionPolicy;
import org.elasticsearch.xpack.stateless.commits.HollowShardsService;
import org.elasticsearch.xpack.stateless.commits.ShardLocalCommitsRefs;
import org.elasticsearch.xpack.stateless.commits.ShardLocalReadersTracker;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.engine.translog.TranslogRecoveryMetrics;
import org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicator;
import org.elasticsearch.xpack.stateless.reshard.ReshardIndexService;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import static org.elasticsearch.common.bytes.BytesReference.bytes;
import static org.elasticsearch.index.codec.vectors.VectorTestUtils.randomFloatVector;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.mockito.Mockito.mock;

public class HollowIndexEngineTests extends EngineTestCase {

    private StatelessCommitService statelessCommitService = mock(StatelessCommitService.class);
    private HollowShardsService hollowShardsService = mock(HollowShardsService.class);

    private HollowIndexEngine newHollowIndexEngine(EngineConfig config, SegmentInfos segmentInfos) {
        return new HollowIndexEngine(
            config,
            statelessCommitService,
            hollowShardsService,
            HollowCommitMetadata.of(segmentInfos),
            segmentInfos
        );
    }

    private EngineConfig hollowEngineConfig(Store store, LongSupplier globalCheckpointSupplier) {
        return config(
            defaultSettings,
            store,
            createTempDir(),
            NoMergePolicy.INSTANCE,
            null,
            null,
            null,
            globalCheckpointSupplier,
            globalCheckpointSupplier == null ? null : () -> RetentionLeases.EMPTY,
            new NoneCircuitBreakerService(),
            null,
            policy -> new HollowIndexEngineDeletionPolicy(new ShardLocalCommitsRefs())
        );
    }

    private void createEmptyStore(Store store, EngineConfig engineConfig) throws Exception {
        final Directory directory = store.directory();
        if (Lucene.indexExists(directory) == false) {
            store.createEmpty();
            final String translogUuid = Translog.createEmptyTranslog(
                engineConfig.getTranslogConfig().getTranslogPath(),
                SequenceNumbers.NO_OPS_PERFORMED,
                shardId,
                primaryTerm.get()
            );
            store.associateIndexWithNewTranslog(translogUuid);
        }
    }

    private IndexEngine newIndexEngine(EngineConfig engineConfig) throws Exception {
        return new IndexEngine(
            engineConfig,
            mock(TranslogReplicator.class),
            (s) -> mock(BlobContainer.class),
            statelessCommitService,
            hollowShardsService,
            mock(SharedBlobCacheWarmingService.class),
            new RefreshManagerService.Noop(),
            mock(ReshardIndexService.class),
            (g) -> Set.of(),
            DocumentParsingProvider.EMPTY_INSTANCE,
            new IndexEngine.EngineMetrics(TranslogRecoveryMetrics.NOOP, MergeMetrics.NOOP, HollowShardsMetrics.NOOP),
            AbstractEngineTestCase.newIndexEngineDynamicSettings(engineConfig.getIndexSettings().getNodeSettings()),
            (si) -> true,
            mock(ShardLocalReadersTracker.class)
        );
    }

    public void testReadOnly() throws Exception {
        IOUtils.close(engine, store);
        try (Store store = createStore()) {
            var globalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
            var engineConfig = config(defaultSettings, store, createTempDir(), NoMergePolicy.INSTANCE, globalCheckpoint::get);
            int numDocs = randomIntBetween(8, 32);

            createEmptyStore(store, engineConfig);

            try (IndexEngine engine = newIndexEngine(engineConfig)) {
                for (int i = 0; i < numDocs; i++) {
                    engine.index(indexForDoc(createParsedDoc(String.valueOf(i), null)));
                }
                waitForOpsToComplete(engine, numDocs - 1);
                engine.refresh("test");
                engine.flushHollow(ActionListener.noop());
            }

            var hollowConfig = hollowEngineConfig(store, globalCheckpoint::get);
            var segmentInfos = hollowConfig.getStore().readLastCommittedSegmentsInfo();
            try (var hollowIndexEngine = newHollowIndexEngine(hollowConfig, segmentInfos)) {
                var exception = LuceneTestCase.TEST_ASSERTS_ENABLED ? AssertionError.class : UnsupportedOperationException.class;
                expectThrows(exception, () -> hollowIndexEngine.index(null));
                expectThrows(exception, () -> hollowIndexEngine.delete(null));
                expectThrows(exception, () -> hollowIndexEngine.noOp(null));
            }
        }
    }

    public void testOpenFromCommitMetadataLoadsSegmentInfosLazily() throws Exception {
        IOUtils.close(engine, store);
        try (Store store = createStore()) {
            var globalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
            var engineConfig = config(defaultSettings, store, createTempDir(), NoMergePolicy.INSTANCE, globalCheckpoint::get);
            int numDocs = randomIntBetween(8, 32);

            createEmptyStore(store, engineConfig);

            try (IndexEngine engine = newIndexEngine(engineConfig)) {
                for (int i = 0; i < numDocs; i++) {
                    engine.index(indexForDoc(createParsedDoc(String.valueOf(i), null)));
                    if (rarely()) {
                        engine.refresh("test");
                    }
                }
                waitForOpsToComplete(engine, numDocs - 1);
                engine.refresh("test");
                engine.flushHollow(ActionListener.noop());
            }

            var hollowConfig = hollowEngineConfig(store, globalCheckpoint::get);
            var segmentInfos = hollowConfig.getStore().readLastCommittedSegmentsInfo();
            var commit = HollowCommitMetadata.of(segmentInfos);
            final DocsStats expectedDocsStats;
            final SeqNoStats expectedSeqNoStats;
            final String expectedHistoryUUID;
            try (var eagerEngine = newHollowIndexEngine(hollowConfig, segmentInfos)) {
                expectedDocsStats = eagerEngine.docStats();
                expectedSeqNoStats = eagerEngine.getSeqNoStats(globalCheckpoint.get());
                expectedHistoryUUID = eagerEngine.getHistoryUUID();
            }
            hollowConfig = hollowEngineConfig(store, globalCheckpoint::get);
            try (var hollowIndexEngine = new HollowIndexEngine(hollowConfig, statelessCommitService, hollowShardsService, commit, null)) {
                assertNull(hollowIndexEngine.getLastCommittedSegmentInfosIfLoaded());
                assertEquals(new CommitStats(segmentInfos), hollowIndexEngine.commitStats());
                assertEquals(expectedDocsStats, hollowIndexEngine.docStats());
                assertEquals(expectedSeqNoStats, hollowIndexEngine.getSeqNoStats(globalCheckpoint.get()));
                assertEquals(expectedHistoryUUID, hollowIndexEngine.getHistoryUUID());
                try (var commitRef = hollowIndexEngine.acquireLastIndexCommit(false)) {
                    var expected = Lucene.getIndexCommit(segmentInfos, store.directory());
                    var actual = commitRef.getIndexCommit();
                    assertEquals(expected.getGeneration(), actual.getGeneration());
                    assertEquals(expected.getSegmentsFileName(), actual.getSegmentsFileName());
                    assertEquals(Set.copyOf(expected.getFileNames()), Set.copyOf(actual.getFileNames()));
                    assertEquals(expected.getSegmentCount(), actual.getSegmentCount());
                    assertEquals(expected.getUserData(), actual.getUserData());
                }
                assertNull("nothing above needs the segment infos", hollowIndexEngine.getLastCommittedSegmentInfosIfLoaded());

                // the lazily loaded segment infos are checked against the commit metadata the engine was opened with
                var loaded = hollowIndexEngine.getLastCommittedSegmentInfos();
                assertEquals(commit, HollowCommitMetadata.of(loaded));
                assertSame(loaded, hollowIndexEngine.getLastCommittedSegmentInfosIfLoaded());
                assertSame(loaded, hollowIndexEngine.getLastCommittedSegmentInfos());
            }
        }
    }

    public void testShardFieldStats() throws Exception {
        IOUtils.close(engine, store);
        try (Store store = createStore()) {
            var globalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
            var engineConfig = config(defaultSettings, store, createTempDir(), NoMergePolicy.INSTANCE, globalCheckpoint::get);
            int numDocs = randomIntBetween(8, 32);

            createEmptyStore(store, engineConfig);

            ShardFieldStats expectedShardFieldStats;
            try (IndexEngine engine = newIndexEngine(engineConfig)) {
                for (int i = 0; i < numDocs; i++) {
                    engine.index(indexForDoc(createParsedDoc(String.valueOf(i), null)));
                }
                waitForOpsToComplete(engine, numDocs - 1);
                engine.refresh("test");
                expectedShardFieldStats = engine.shardFieldStats();
                assertEquals(expectedShardFieldStats.numSegments(), engine.segments().size());
                engine.flushHollow(ActionListener.noop());
            }

            var hollowConfig = hollowEngineConfig(store, globalCheckpoint::get);
            var segmentInfos = hollowConfig.getStore().readLastCommittedSegmentsInfo();
            try (var hollowIndexEngine = newHollowIndexEngine(hollowConfig, segmentInfos)) {
                assertEquals(expectedShardFieldStats, hollowIndexEngine.shardFieldStats());
            }
        }
    }

    public void testDocStats() throws Exception {
        IOUtils.close(engine, store);
        try (Store store = createStore()) {
            var globalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
            var engineConfig = config(defaultSettings, store, createTempDir(), NoMergePolicy.INSTANCE, globalCheckpoint::get);
            int numDocs = randomIntBetween(8, 32);

            createEmptyStore(store, engineConfig);

            DocsStats expectedDocStats;
            try (IndexEngine engine = newIndexEngine(engineConfig)) {
                for (int i = 0; i < numDocs; i++) {
                    engine.index(indexForDoc(createParsedDoc(String.valueOf(i), null)));
                }
                waitForOpsToComplete(engine, numDocs - 1);
                engine.refresh("test");
                expectedDocStats = engine.docStats();
                assertEquals(expectedDocStats.getCount(), numDocs);
                engine.flushHollow(ActionListener.noop());
            }

            var hollowConfig = hollowEngineConfig(store, globalCheckpoint::get);
            var segmentInfos = hollowConfig.getStore().readLastCommittedSegmentsInfo();
            try (var hollowIndexEngine = newHollowIndexEngine(hollowConfig, segmentInfos)) {
                assertEquals(expectedDocStats, hollowIndexEngine.docStats());
            }
        }
    }

    public void testSegmentStats() throws Exception {
        IOUtils.close(engine, store);
        try (Store store = createStore()) {
            var globalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
            var engineConfig = config(defaultSettings, store, createTempDir(), NoMergePolicy.INSTANCE, globalCheckpoint::get);
            int numDocs = randomIntBetween(8, 32);

            createEmptyStore(store, engineConfig);

            try (IndexEngine engine = newIndexEngine(engineConfig)) {
                for (int i = 0; i < numDocs; i++) {
                    engine.index(indexForDoc(createParsedDoc(String.valueOf(i), null)));
                }
                waitForOpsToComplete(engine, numDocs - 1);
                engine.refresh("test");
                final var segmentsStats = engine.segmentsStats(true, true);
                assertEquals(segmentsStats.getCount(), engine.segments().size());
                engine.flushHollow(ActionListener.noop());
            }

            var hollowConfig = hollowEngineConfig(store, globalCheckpoint::get);
            var segmentInfos = hollowConfig.getStore().readLastCommittedSegmentsInfo();
            try (var hollowIndexEngine = newHollowIndexEngine(hollowConfig, segmentInfos)) {
                var segmentsStats = hollowIndexEngine.segmentsStats(true, true);
                assertThat(segmentsStats, equalTo(new SegmentsStats())); // should be empty for hollow shards
            }
        }
    }

    @Override
    protected String defaultMapping() {
        return """
            {
              "properties": {
                "dv": {
                  "type": "dense_vector",
                  "dims": 3,
                  "similarity": "cosine"
                },
                "sv": {
                  "type": "sparse_vector"
                }
              }
            }
            """;
    }

    public void testVectorStats() throws Exception {
        IOUtils.close(engine, store);
        try (Store store = createStore()) {
            var globalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
            var engineConfig = config(defaultSettings, store, createTempDir(), NoMergePolicy.INSTANCE, globalCheckpoint::get);
            var documentMapper = engineConfig.getMapperService().documentMapper();
            var mappingLookup = engineConfig.getMapperService().mappingLookup();
            int numDocs = randomIntBetween(8, 32);

            createEmptyStore(store, engineConfig);

            try (IndexEngine engine = newIndexEngine(engineConfig)) {
                for (int i = 0; i < numDocs; i++) {
                    var denseVectorSource = JsonXContent.contentBuilder().startObject().array("dv", randomFloatVector(3)).endObject();
                    var denseVectorDoc = documentMapper.parse(new SourceToParse("dv_" + i, bytes(denseVectorSource), XContentType.JSON));
                    engine.index(indexForDoc(denseVectorDoc));

                    var sparseVectorSource = JsonXContent.contentBuilder()
                        .startObject()
                        .field("sv")
                        .value(Map.of("a", randomPositiveFloat(), "b", randomPositiveFloat()))
                        .endObject();
                    var sparseVectorDoc = documentMapper.parse(new SourceToParse("sv_" + i, bytes(sparseVectorSource), XContentType.JSON));
                    engine.index(indexForDoc(sparseVectorDoc));
                }

                waitForOpsToComplete(engine, numDocs - 1);
                engine.refresh("test");
                assertThat(engine.denseVectorStats(mappingLookup).getValueCount(), greaterThan(0L));
                assertThat(engine.sparseVectorStats(mappingLookup).getValueCount(), greaterThan(0L));
                engine.flushHollow(ActionListener.noop());
            }

            var hollowConfig = hollowEngineConfig(store, globalCheckpoint::get);
            var segmentInfos = hollowConfig.getStore().readLastCommittedSegmentsInfo();
            try (var e = newHollowIndexEngine(hollowConfig, segmentInfos)) {
                assertThat(e.denseVectorStats(mappingLookup).getValueCount(), equalTo(0L)); // should be empty for hollow shards
                assertThat(e.sparseVectorStats(mappingLookup).getValueCount(), equalTo(0L)); // should be empty for hollow shards
            }
        }
    }

    public void testRefreshWhileReadLockHeld() throws Exception {
        final var completedRefreshes = new AtomicInteger();
        final var listener = new ReferenceManager.RefreshListener() {
            @Override
            public void beforeRefresh() {}

            @Override
            public void afterRefresh(boolean didRefresh) {
                completedRefreshes.incrementAndGet();
            }
        };

        withHollowIndexEngine(listener, (hollowIndexEngine, engineResetLock) -> {
            final var readLockHeld = new CountDownLatch(1);
            final var releaseReadLock = new CountDownLatch(1);
            final var readLockHolder = new Thread(() -> {
                engineResetLock.readLock().lock();
                try {
                    readLockHeld.countDown();
                    safeAwait(releaseReadLock);
                } finally {
                    engineResetLock.readLock().unlock();
                }
            });
            readLockHolder.start();
            try {
                safeAwait(readLockHeld);
                hollowIndexEngine.refresh("post_recovery");
                assertThat(completedRefreshes.get(), equalTo(1));
            } finally {
                releaseReadLock.countDown();
                readLockHolder.join();
            }
        });
    }

    public void testRefreshWhileWriteLockHeldByCurrentThread() throws Exception {
        final var completedRefreshes = new AtomicInteger();
        final var listener = new ReferenceManager.RefreshListener() {
            @Override
            public void beforeRefresh() {}

            @Override
            public void afterRefresh(boolean didRefresh) {
                completedRefreshes.incrementAndGet();
            }
        };

        withHollowIndexEngine(listener, (hollowIndexEngine, engineResetLock) -> {
            engineResetLock.writeLock().lock();
            try {
                hollowIndexEngine.refresh("hollowing");
                assertThat(completedRefreshes.get(), equalTo(1));
            } finally {
                engineResetLock.writeLock().unlock();
            }
        });
    }

    public void testConcurrentRefreshSerializesAndMaybeRefreshSkips() throws Exception {
        final var inFlight = new AtomicInteger();
        final var maxInFlight = new AtomicInteger();
        final var completedRefreshes = new AtomicInteger();
        final var pauseFirstRefresh = new AtomicBoolean(true);
        final var enteredBeforeRefresh = new CountDownLatch(1);
        final var releaseBeforeRefresh = new CountDownLatch(1);
        final var reentrantReadLockSucceeded = new AtomicBoolean(false);
        final var resetLockRef = new AtomicReference<EngineResetLock>();

        final var listener = new ReferenceManager.RefreshListener() {
            @Override
            public void beforeRefresh() {
                int concurrent = inFlight.incrementAndGet();
                maxInFlight.accumulateAndGet(concurrent, Math::max);
                if (pauseFirstRefresh.compareAndSet(true, false)) {
                    enteredBeforeRefresh.countDown();
                    safeAwait(releaseBeforeRefresh);
                    // Re-acquire readLock while a writer (resetEngine) is queued; must be reentrant and not deadlock.
                    final var readLock = resetLockRef.get().readLock();
                    readLock.lock();
                    try {
                        reentrantReadLockSucceeded.set(true);
                    } finally {
                        readLock.unlock();
                    }
                }
            }

            @Override
            public void afterRefresh(boolean didRefresh) {
                inFlight.decrementAndGet();
                completedRefreshes.incrementAndGet();
            }
        };

        withHollowIndexEngine(listener, (hollowIndexEngine, engineResetLock) -> {
            resetLockRef.set(engineResetLock);

            final var firstRefreshThread = new Thread(() -> hollowIndexEngine.refresh("first"));
            final var secondRefreshStarted = new CountDownLatch(1);
            final var secondRefreshDone = new CountDownLatch(1);
            final var secondRefreshThread = new Thread(() -> {
                secondRefreshStarted.countDown();
                hollowIndexEngine.refresh("second");
                secondRefreshDone.countDown();
            });
            final var resetWriterStarted = new CountDownLatch(1);
            final var resetWriterAcquired = new CountDownLatch(1);
            final var resetWriterThread = new Thread(() -> {
                resetWriterStarted.countDown();
                engineResetLock.writeLock().lock();
                try {
                    resetWriterAcquired.countDown();
                } finally {
                    engineResetLock.writeLock().unlock();
                }
            });

            firstRefreshThread.start();
            try {
                safeAwait(enteredBeforeRefresh);

                // maybeRefresh must not block and must skip listeners while refresh is in progress.
                final var maybeResult = new PlainActionFuture<Engine.RefreshResult>();
                hollowIndexEngine.maybeRefresh("maybe_during_refresh", maybeResult);
                safeGet(maybeResult);
                assertThat(completedRefreshes.get(), equalTo(0));

                // A second blocking refresh must wait behind refreshListenersLock.
                secondRefreshThread.start();
                safeAwait(secondRefreshStarted);
                assertBusy(() -> assertThat(secondRefreshThread.getState(), equalTo(Thread.State.WAITING)));
                assertThat(secondRefreshDone.getCount(), equalTo(1L));

                // A resetEngine writer queues on writeLock while firstRefreshThread still holds readLock.
                resetWriterThread.start();
                safeAwait(resetWriterStarted);
                assertBusy(() -> assertThat(resetWriterThread.getState(), equalTo(Thread.State.WAITING)));
            } finally {
                releaseBeforeRefresh.countDown();
            }
            firstRefreshThread.join();
            secondRefreshThread.join();
            resetWriterThread.join();

            assertTrue(reentrantReadLockSucceeded.get());
            assertThat(resetWriterAcquired.getCount(), equalTo(0L));
            assertThat(completedRefreshes.get(), equalTo(2));
            assertThat(maxInFlight.get(), equalTo(1));
        });
    }

    public void testMaybeRefreshSkipsWhileWriteLockHeld() throws Exception {
        final var completedRefreshes = new AtomicInteger();
        final var listener = new ReferenceManager.RefreshListener() {
            @Override
            public void beforeRefresh() {}

            @Override
            public void afterRefresh(boolean didRefresh) {
                completedRefreshes.incrementAndGet();
            }
        };

        withHollowIndexEngine(listener, (hollowIndexEngine, engineResetLock) -> {
            final var writeLockHeld = new CountDownLatch(1);
            final var releaseWriteLock = new CountDownLatch(1);
            final var writeLockHolder = new Thread(() -> {
                engineResetLock.writeLock().lock();
                try {
                    writeLockHeld.countDown();
                    safeAwait(releaseWriteLock);
                } finally {
                    engineResetLock.writeLock().unlock();
                }
            });
            writeLockHolder.start();
            try {
                safeAwait(writeLockHeld);
                final var maybeDuringReset = new PlainActionFuture<Engine.RefreshResult>();
                hollowIndexEngine.maybeRefresh("maybe_during_reset", maybeDuringReset);
                safeGet(maybeDuringReset);
                assertThat(completedRefreshes.get(), equalTo(0));
            } finally {
                releaseWriteLock.countDown();
                writeLockHolder.join();
            }
        });
    }

    @FunctionalInterface
    private interface HollowEngineConsumer {
        void accept(HollowIndexEngine hollowIndexEngine, EngineResetLock engineResetLock) throws Exception;
    }

    private void withHollowIndexEngine(ReferenceManager.RefreshListener refreshListener, HollowEngineConsumer consumer) throws Exception {
        IOUtils.close(engine, store);
        try (Store store = createStore()) {
            var globalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
            var engineConfig = config(defaultSettings, store, createTempDir(), NoMergePolicy.INSTANCE, globalCheckpoint::get);
            createEmptyStore(store, engineConfig);

            try (IndexEngine indexEngine = newIndexEngine(engineConfig)) {
                indexEngine.index(indexForDoc(createParsedDoc("1", null)));
                waitForOpsToComplete(indexEngine, 0);
                indexEngine.refresh("test");
                indexEngine.flushHollow(ActionListener.noop());
            }

            final var baseHollowConfig = hollowEngineConfig(store, globalCheckpoint::get);
            final var hollowConfig = EngineConfig.builder(baseHollowConfig).externalRefreshListener(List.of(refreshListener)).build();
            final var segmentInfos = hollowConfig.getStore().readLastCommittedSegmentsInfo();

            try (var hollowIndexEngine = newHollowIndexEngine(hollowConfig, segmentInfos)) {
                consumer.accept(hollowIndexEngine, hollowConfig.getEngineResetLock());
            }
        }
    }

    private static float randomPositiveFloat() {
        return randomFloatBetween(0, 1, true);
    }
}
