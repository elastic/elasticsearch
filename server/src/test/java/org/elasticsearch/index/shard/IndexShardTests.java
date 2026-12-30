/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.shard;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexFormatTooNewException;
import org.apache.lucene.index.IndexFormatTooOldException;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LogByteSizeMergePolicy;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.search.ReferenceManager;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.Constants;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.flush.FlushRequest;
import org.elasticsearch.action.admin.indices.forcemerge.ForceMergeRequest;
import org.elasticsearch.action.admin.indices.stats.CommonStats;
import org.elasticsearch.action.admin.indices.stats.CommonStatsFlags;
import org.elasticsearch.action.admin.indices.stats.ShardStats;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.routing.AllocationId;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingHelper;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.lucene.uid.Versions;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ReleasableLock;
import org.elasticsearch.common.util.concurrent.RunOnce;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.engine.CommitStats;
import org.elasticsearch.index.engine.DocIdSeqNoAndSource;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.engine.EngineFactory;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.engine.FlushFailedEngineException;
import org.elasticsearch.index.engine.FlushMetrics;
import org.elasticsearch.index.engine.InternalEngine;
import org.elasticsearch.index.engine.InternalEngineFactory;
import org.elasticsearch.index.engine.PendingTranslogRecoveryException;
import org.elasticsearch.index.engine.ReadOnlyEngine;
import org.elasticsearch.index.engine.Segment;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.FieldDataStats;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.index.fielddata.IndexFieldDataService;
import org.elasticsearch.index.flush.FlushStats;
import org.elasticsearch.index.mapper.BytesSource;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapping;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.mapper.VersionFieldMapper;
import org.elasticsearch.index.seqno.ReplicationTracker;
import org.elasticsearch.index.seqno.RetentionLease;
import org.elasticsearch.index.seqno.RetentionLeaseSyncer;
import org.elasticsearch.index.seqno.RetentionLeases;
import org.elasticsearch.index.seqno.SeqNoStats;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.store.ReleaseCountingShardCodecState;
import org.elasticsearch.index.store.ShardCodecState;
import org.elasticsearch.index.store.ShardCodecStateDirectory;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.index.store.StoreStats;
import org.elasticsearch.index.store.StoreUtils;
import org.elasticsearch.index.translog.TestTranslog;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.index.translog.TranslogCorruptedException;
import org.elasticsearch.index.translog.TranslogStats;
import org.elasticsearch.indices.IndicesQueryCache;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.indices.fielddata.cache.IndicesFieldDataCache;
import org.elasticsearch.indices.recovery.FailureStrategy;
import org.elasticsearch.indices.recovery.RecoveryCancelledException;
import org.elasticsearch.indices.recovery.RecoveryFailedException;
import org.elasticsearch.indices.recovery.RecoveryListener;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.indices.recovery.RecoveryState;
import org.elasticsearch.indices.recovery.RecoveryTarget;
import org.elasticsearch.plugins.internal.XContentMeteringParserDecorator;
import org.elasticsearch.repositories.IndexId;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.snapshots.Snapshot;
import org.elasticsearch.snapshots.SnapshotId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.metric.MetricAttributes;
import org.elasticsearch.test.CorruptionUtils;
import org.elasticsearch.test.DummyShardLock;
import org.elasticsearch.test.FieldMaskingReader;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.test.store.MockFSDirectoryFactory;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.junit.Assert;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.LongFunction;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.elasticsearch.common.lucene.Lucene.cleanLuceneIndex;
import static org.elasticsearch.index.IndexSettings.INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;
import static org.elasticsearch.xcontent.ToXContent.EMPTY_PARAMS;
import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.containsStringIgnoringCase;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.hasToString;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.matchesRegex;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.oneOf;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

/**
 * Simple unit-test IndexShard related operations.
 */
public class IndexShardTests extends IndexShardTestCase {

    private final RecordingMeterRegistry flushMeterRegistry = new RecordingMeterRegistry();

    @Before
    public void useRecordingFlushMetrics() {
        flushMetrics = new FlushMetrics(flushMeterRegistry);
    }

    public static ShardStateMetadata load(Logger logger, Path... shardPaths) throws IOException {
        return ShardStateMetadata.FORMAT.loadLatestState(logger, NamedXContentRegistry.EMPTY, shardPaths);
    }

    public static void write(ShardStateMetadata shardStateMetadata, Path... shardPaths) throws IOException {
        ShardStateMetadata.FORMAT.writeAndCleanup(shardStateMetadata, shardPaths);
    }

    public static Engine getEngineFromShard(IndexShard shard) {
        return shard.getEngineOrNull();
    }

    public void testWriteShardState() throws Exception {
        try (NodeEnvironment env = newNodeEnvironment()) {
            ShardId id = new ShardId("foo", "fooUUID", 1);
            boolean primary = randomBoolean();
            AllocationId allocationId = randomBoolean() ? null : randomAllocationId();
            ShardStateMetadata state1 = new ShardStateMetadata(primary, "fooUUID", allocationId);
            write(state1, env.availableShardPaths(id));
            ShardStateMetadata shardStateMetadata = load(logger, env.availableShardPaths(id));
            assertEquals(shardStateMetadata, state1);

            ShardStateMetadata state2 = new ShardStateMetadata(primary, "fooUUID", allocationId);
            write(state2, env.availableShardPaths(id));
            shardStateMetadata = load(logger, env.availableShardPaths(id));
            assertEquals(shardStateMetadata, state1);

            ShardStateMetadata state3 = new ShardStateMetadata(primary, "fooUUID", allocationId);
            write(state3, env.availableShardPaths(id));
            shardStateMetadata = load(logger, env.availableShardPaths(id));
            assertEquals(shardStateMetadata, state3);
            assertEquals("fooUUID", state3.indexUUID);
        }
    }

    public void testSegmentStatsIncludeShardCodecStateOnce() throws Exception {
        IndexShard shard = newStartedShard();
        try {
            var directory = shard.store().directory();
            long before = shard.segmentStats(false, false).getCodecMemoryInBytes();
            ShardCodecStateDirectory.getOrCreate(directory, ShardCodecState.class, () -> () -> 1024L);
            long expected = ShardCodecStateDirectory.ramBytesUsed(directory);
            assertTrue(expected >= before + 1024);
            assertEquals(expected, shard.segmentStats(false, false).getCodecMemoryInBytes());
            assertEquals(expected, shard.segmentStats(true, true).getCodecMemoryInBytes());
        } finally {
            closeShards(shard);
        }
    }

    public void testPersistenceStateMetadataPersistence() throws Exception {
        IndexShard shard = newStartedShard();
        final Path shardStatePath = shard.shardPath().getShardStatePath();
        ShardStateMetadata shardStateMetadata = load(logger, shardStatePath);
        assertEquals(getShardStateMetadata(shard), shardStateMetadata);
        ShardRouting routing = shard.shardRouting;
        IndexShardTestCase.updateRoutingEntry(shard, routing);

        shardStateMetadata = load(logger, shardStatePath);
        assertEquals(shardStateMetadata, getShardStateMetadata(shard));
        assertEquals(
            shardStateMetadata,
            new ShardStateMetadata(routing.primary(), shard.indexSettings().getUUID(), routing.allocationId())
        );

        routing = shard.shardRouting.relocate("some node", 42L, RecoveryPriority.RELOCATION_CAN_REMAIN_NO);
        IndexShardTestCase.updateRoutingEntry(shard, routing);
        shardStateMetadata = load(logger, shardStatePath);
        assertEquals(shardStateMetadata, getShardStateMetadata(shard));
        assertEquals(
            shardStateMetadata,
            new ShardStateMetadata(routing.primary(), shard.indexSettings().getUUID(), routing.allocationId())
        );
        closeShards(shard);
    }

    public void testFailShard() throws Exception {
        allowShardFailures();
        IndexShard shard = newStartedShard();
        final ShardPath shardPath = shard.shardPath();
        assertNotNull(shardPath);
        // fail shard
        shard.failShard("test shard fail", new CorruptIndexException("", ""));
        closeShardNoCheck(shard);
        shard.store().close();
        // check state file still exists
        ShardStateMetadata shardStateMetadata = load(logger, shardPath.getShardStatePath());
        assertEquals(shardStateMetadata, getShardStateMetadata(shard));
        // but index can't be opened for a failed shard
        assertThat(
            "store index should be corrupted",
            StoreUtils.canOpenIndex(
                logger,
                shardPath.resolveIndex(),
                shard.shardId(),
                (shardId, lockTimeoutMS, details) -> new DummyShardLock(shardId)
            ),
            equalTo(false)
        );
    }

    public void testAsyncCloseShard() throws Exception {
        final var shard = newStartedShard();
        final var store = shard.store();
        final var storeCloser = new RunOnce(store::close);
        final var engine = Objects.requireNonNull(shard.getEngineOrNull());

        final var closeFuture = new PlainActionFuture<Void>();
        final var closeTasks = new ArrayList<Runnable>();
        shard.close(getTestName(), randomBoolean(), closeTasks::add, closeFuture);

        if (randomBoolean()) {
            storeCloser.run();
        }

        assertFalse(closeFuture.isDone());
        assertThat(closeTasks, hasSize(1));
        assertEquals(IndexShardState.CLOSED, shard.state());
        assertNull(shard.getEngineOrNull());
        EngineTestCase.ensureOpen(engine); // does not throw ACE

        if (randomBoolean()) {
            storeCloser.run();
        }
        assertTrue(store.hasReferences());

        closeTasks.forEach(Runnable::run);
        storeCloser.run();
        assertFalse(store.hasReferences());
    }

    ShardStateMetadata getShardStateMetadata(IndexShard shard) {
        ShardRouting shardRouting = shard.routingEntry();
        if (shardRouting == null) {
            return null;
        } else {
            return new ShardStateMetadata(shardRouting.primary(), shard.indexSettings().getUUID(), shardRouting.allocationId());
        }
    }

    private AllocationId randomAllocationId() {
        AllocationId allocationId = AllocationId.newInitializing();
        if (randomBoolean()) {
            allocationId = AllocationId.newRelocation(allocationId);
        }
        return allocationId;
    }

    private static IndexMetadata newTestIndexMetadata() {
        Settings settings = indexSettings(IndexVersion.current(), 1, 1).build();
        return IndexMetadata.builder("test").putMapping("""
            { "properties": { "foo":  { "type": "text"}}}""").settings(settings).primaryTerm(0, 1).build();
    }

    public void testDefaultMergePolicyIsTimeBasedOnlyForDataStreams() throws IOException {
        String noTimestamp = """
            { "properties": { "foo": { "type": "text" } } }""";
        String timestamp = """
            { "properties": { "@timestamp": { "type": "date" } } }""";
        String dataStreamTimestamp = """
            {
              "_data_stream_timestamp": { "enabled": true },
              "properties": { "@timestamp": { "type": "date" } }
            }""";

        IndexVersion newVersion = IndexVersionUtils.randomVersionOnOrAfter(IndexVersions.TIME_BASED_MERGE_POLICY_REQUIRES_DATA_STREAM);
        assertDefaultMergePolicy(newVersion, noTimestamp, TieredMergePolicy.class, false);
        assertDefaultMergePolicy(newVersion, timestamp, TieredMergePolicy.class, true);
        assertDefaultMergePolicy(newVersion, dataStreamTimestamp, LogByteSizeMergePolicy.class, true);

        // Existing indices keep their current policy.
        IndexVersion oldVersion = IndexVersionUtils.randomPreviousCompatibleWriteVersion(
            IndexVersions.TIME_BASED_MERGE_POLICY_REQUIRES_DATA_STREAM
        );
        assertDefaultMergePolicy(oldVersion, noTimestamp, TieredMergePolicy.class, false);
        assertDefaultMergePolicy(oldVersion, timestamp, LogByteSizeMergePolicy.class, true);
        assertDefaultMergePolicy(oldVersion, dataStreamTimestamp, LogByteSizeMergePolicy.class, true);
    }

    private void assertDefaultMergePolicy(
        IndexVersion version,
        String mapping,
        Class<? extends MergePolicy> expectedPolicy,
        boolean expectLeafSorter
    ) throws IOException {
        IndexMetadata metadata = IndexMetadata.builder("test")
            .putMapping(mapping)
            .settings(indexSettings(version, 1, 0))
            .primaryTerm(0, 1)
            .build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        try {
            recoverShardFromStore(shard);
            EngineConfig config = getEngine(shard).config();
            assertThat(config.getMergePolicy(), instanceOf(expectedPolicy));
            assertEquals(expectLeafSorter, config.getLeafSorter() != null);
        } finally {
            closeShards(shard);
        }
    }

    public void testShardStateMetaHashCodeEquals() {
        AllocationId allocationId = randomBoolean() ? null : randomAllocationId();
        ShardStateMetadata meta = new ShardStateMetadata(
            randomBoolean(),
            randomRealisticUnicodeOfCodepointLengthBetween(1, 10),
            allocationId
        );

        assertEquals(meta, new ShardStateMetadata(meta.primary, meta.indexUUID, meta.allocationId));
        assertEquals(meta.hashCode(), new ShardStateMetadata(meta.primary, meta.indexUUID, meta.allocationId).hashCode());

        assertFalse(meta.equals(new ShardStateMetadata(meta.primary == false, meta.indexUUID, meta.allocationId)));
        assertFalse(meta.equals(new ShardStateMetadata(meta.primary == false, meta.indexUUID + "foo", meta.allocationId)));
        assertFalse(meta.equals(new ShardStateMetadata(meta.primary == false, meta.indexUUID + "foo", randomAllocationId())));
        Set<Integer> hashCodes = new HashSet<>();
        for (int i = 0; i < 30; i++) { // just a sanity check that we impl hashcode
            allocationId = randomBoolean() ? null : randomAllocationId();
            meta = new ShardStateMetadata(randomBoolean(), randomRealisticUnicodeOfCodepointLengthBetween(1, 10), allocationId);
            hashCodes.add(meta.hashCode());
        }
        assertTrue("more than one unique hashcode expected but got: " + hashCodes.size(), hashCodes.size() > 1);

    }

    public void testClosesPreventsNewOperations() throws Exception {
        IndexShard indexShard = newStartedShard();
        closeShards(indexShard);
        assertThat(indexShard.getActiveOperationsCount(), equalTo(0));
        expectThrows(IndexShardClosedException.class, () -> indexShard.acquirePrimaryOperationPermit(null, writeExecutor));
        expectThrows(
            IndexShardClosedException.class,
            () -> indexShard.acquireAllPrimaryOperationsPermits(null, TimeValue.timeValueSeconds(30L))
        );
        expectThrows(
            IndexShardClosedException.class,
            () -> indexShard.acquireReplicaOperationPermit(
                indexShard.getPendingPrimaryTerm(),
                UNASSIGNED_SEQ_NO,
                randomNonNegativeLong(),
                null,
                writeExecutor
            )
        );
        expectThrows(
            IndexShardClosedException.class,
            () -> indexShard.acquireAllReplicaOperationsPermits(
                indexShard.getPendingPrimaryTerm(),
                UNASSIGNED_SEQ_NO,
                randomNonNegativeLong(),
                null,
                TimeValue.timeValueSeconds(30L)
            )
        );
    }

    public void testRunUnderPrimaryPermitRunsUnderPrimaryPermit() throws IOException {
        final IndexShard indexShard = newStartedShard(true);
        try {
            assertThat(indexShard.getActiveOperationsCount(), equalTo(0));
            indexShard.runUnderPrimaryPermit(
                () -> assertThat(indexShard.getActiveOperationsCount(), equalTo(1)),
                e -> fail(e.toString()),
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            assertThat(indexShard.getActiveOperationsCount(), equalTo(0));
        } finally {
            closeShards(indexShard);
        }
    }

    public void testRunUnderPrimaryPermitOnFailure() throws IOException {
        final IndexShard indexShard = newStartedShard(true);
        final AtomicBoolean invoked = new AtomicBoolean();
        try {
            indexShard.runUnderPrimaryPermit(() -> { throw new RuntimeException("failure"); }, e -> {
                assertThat(e, instanceOf(RuntimeException.class));
                assertThat(e.getMessage(), equalTo("failure"));
                invoked.set(true);
            }, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            assertTrue(invoked.get());
        } finally {
            closeShards(indexShard);
        }
    }

    public void testRunUnderPrimaryPermitDelaysToExecutorWhenBlocked() throws Exception {
        final IndexShard indexShard = newStartedShard(true);
        try {
            final PlainActionFuture<Releasable> onAcquired = new PlainActionFuture<>();
            indexShard.acquireAllPrimaryOperationsPermits(onAcquired, new TimeValue(Long.MAX_VALUE, TimeUnit.NANOSECONDS));
            final Releasable permit = onAcquired.actionGet();
            final CountDownLatch latch = new CountDownLatch(1);
            final String expectedThreadPoolName;
            final Executor executorOnDelay;
            if (randomBoolean()) {
                expectedThreadPoolName = ThreadPool.Names.GENERIC;
                executorOnDelay = EsExecutors.DIRECT_EXECUTOR_SERVICE;
            } else {
                expectedThreadPoolName = randomFrom(ThreadPool.Names.FLUSH, ThreadPool.Names.GENERIC, ThreadPool.Names.MANAGEMENT);
                executorOnDelay = threadPool.executor(expectedThreadPoolName);
            }
            indexShard.runUnderPrimaryPermit(() -> {
                assertThat(Thread.currentThread().getName(), containsString('[' + expectedThreadPoolName + ']'));
                latch.countDown();
            }, e -> fail(e.toString()), executorOnDelay);
            permit.close();
            latch.await();
            // we could race and assert on the count before the permit is returned
            assertBusy(() -> assertThat(indexShard.getActiveOperationsCount(), equalTo(0)));
        } finally {
            closeShards(indexShard);
        }
    }

    public void testRejectOperationPermitWithHigherTermWhenNotStarted() throws IOException {
        IndexShard indexShard = newShard(false);
        expectThrows(
            IndexShardNotStartedException.class,
            () -> randomReplicaOperationPermitAcquisition(
                indexShard,
                indexShard.getPendingPrimaryTerm() + randomIntBetween(1, 100),
                UNASSIGNED_SEQ_NO,
                randomNonNegativeLong(),
                new PlainActionFuture<>()
            )
        );
        closeShards(indexShard);
    }

    public void testPrimaryPromotionDelaysOperations() throws IOException, BrokenBarrierException, InterruptedException {
        final IndexShard indexShard = newShard(false);
        recoveryEmptyReplica(indexShard, randomBoolean());

        final int operations = scaledRandomIntBetween(1, 64);
        final CyclicBarrier barrier = new CyclicBarrier(1 + operations);
        final CountDownLatch latch = new CountDownLatch(operations);
        final CountDownLatch operationLatch = new CountDownLatch(1);
        final List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < operations; i++) {
            final String id = "t_" + i;
            final Thread thread = new Thread(() -> {
                try {
                    barrier.await();
                } catch (final BrokenBarrierException | InterruptedException e) {
                    throw new RuntimeException(e);
                }
                indexShard.acquireReplicaOperationPermit(
                    indexShard.getPendingPrimaryTerm(),
                    indexShard.getLastKnownGlobalCheckpoint(),
                    indexShard.getMaxSeqNoOfUpdatesOrDeletes(),
                    new ActionListener<Releasable>() {
                        @Override
                        public void onResponse(Releasable releasable) {
                            latch.countDown();
                            try {
                                operationLatch.await();
                            } catch (final InterruptedException e) {
                                throw new RuntimeException(e);
                            }
                            releasable.close();
                        }

                        @Override
                        public void onFailure(Exception e) {
                            throw new RuntimeException(e);
                        }
                    },
                    writeExecutor
                );
            });
            thread.start();
            threads.add(thread);
        }

        barrier.await();
        latch.await();

        final ShardRouting replicaRouting = indexShard.routingEntry();
        promoteReplica(
            indexShard,
            Collections.singleton(replicaRouting.allocationId().getId()),
            new IndexShardRoutingTable.Builder(replicaRouting.shardId()).addShard(
                TestShardRouting.newShardRouting(replicaRouting.shardId(), "ignored", true, ShardRoutingState.STARTED)
            ).addShard(replicaRouting).build()
        );

        final int delayedOperations = scaledRandomIntBetween(1, 64);
        final CyclicBarrier delayedOperationsBarrier = new CyclicBarrier(1 + delayedOperations);
        final CountDownLatch delayedOperationsLatch = new CountDownLatch(delayedOperations);
        final AtomicLong counter = new AtomicLong();
        final List<Thread> delayedThreads = new ArrayList<>();
        for (int i = 0; i < delayedOperations; i++) {
            final String id = "d_" + i;
            final Thread thread = new Thread(() -> {
                try {
                    delayedOperationsBarrier.await();
                } catch (final BrokenBarrierException | InterruptedException e) {
                    throw new RuntimeException(e);
                }
                indexShard.acquirePrimaryOperationPermit(new ActionListener<Releasable>() {
                    @Override
                    public void onResponse(Releasable releasable) {
                        counter.incrementAndGet();
                        releasable.close();
                        delayedOperationsLatch.countDown();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        throw new RuntimeException(e);
                    }
                }, writeExecutor);
            });
            thread.start();
            delayedThreads.add(thread);
        }

        delayedOperationsBarrier.await();

        assertThat(counter.get(), equalTo(0L));

        operationLatch.countDown();
        for (final Thread thread : threads) {
            thread.join();
        }

        delayedOperationsLatch.await();

        assertThat(counter.get(), equalTo((long) delayedOperations));

        for (final Thread thread : delayedThreads) {
            thread.join();
        }

        closeShards(indexShard);
    }

    /**
     * This test makes sure that people can use the shard routing entry + take an operation permit to check whether a shard was already
     * promoted to a primary.
     */
    public void testPublishingOrderOnPromotion() throws IOException, InterruptedException, BrokenBarrierException {
        final IndexShard indexShard = newShard(false);
        recoveryEmptyReplica(indexShard, randomBoolean());
        final long promotedTerm = indexShard.getPendingPrimaryTerm() + 1;
        final CyclicBarrier barrier = new CyclicBarrier(2);
        final AtomicBoolean stop = new AtomicBoolean();
        final Thread thread = new Thread(() -> {
            try {
                barrier.await();
            } catch (final BrokenBarrierException | InterruptedException e) {
                throw new RuntimeException(e);
            }
            while (stop.get() == false) {
                if (indexShard.routingEntry().primary()) {
                    assertThat(indexShard.getPendingPrimaryTerm(), equalTo(promotedTerm));
                    final PlainActionFuture<Releasable> permitAcquiredFuture = new PlainActionFuture<>();
                    indexShard.acquirePrimaryOperationPermit(permitAcquiredFuture, EsExecutors.DIRECT_EXECUTOR_SERVICE);
                    try (Releasable ignored = permitAcquiredFuture.actionGet()) {
                        assertThat(indexShard.getReplicationGroup(), notNullValue());
                    }
                }
            }
        });
        thread.start();

        barrier.await();
        final ShardRouting replicaRouting = indexShard.routingEntry();
        promoteReplica(
            indexShard,
            Collections.singleton(replicaRouting.allocationId().getId()),
            new IndexShardRoutingTable.Builder(replicaRouting.shardId()).addShard(
                TestShardRouting.newShardRouting(replicaRouting.shardId(), "ignored", true, ShardRoutingState.STARTED)
            ).addShard(replicaRouting).build()
        );

        stop.set(true);
        thread.join();
        closeShards(indexShard);
    }

    public void testPrimaryFillsSeqNoGapsOnPromotion() throws Exception {
        final IndexShard indexShard = newShard(false);
        recoveryEmptyReplica(indexShard, randomBoolean());

        // most of the time this is large enough that most of the time there will be at least one gap
        final int operations = 1024 - scaledRandomIntBetween(0, 1024);
        final Result result = indexOnReplicaWithGaps(indexShard, operations, Math.toIntExact(SequenceNumbers.NO_OPS_PERFORMED));

        final int maxSeqNo = result.maxSeqNo;

        // promote the replica
        final ShardRouting replicaRouting = indexShard.routingEntry();
        promoteReplica(
            indexShard,
            Collections.singleton(replicaRouting.allocationId().getId()),
            new IndexShardRoutingTable.Builder(replicaRouting.shardId()).addShard(
                TestShardRouting.newShardRouting(replicaRouting.shardId(), "ignored", true, ShardRoutingState.STARTED)
            ).addShard(replicaRouting).build()
        );

        /*
         * This operation completing means that the delay operation executed as part of increasing the primary term has completed and the
         * gaps are filled.
         */
        final CountDownLatch latch = new CountDownLatch(1);
        indexShard.acquirePrimaryOperationPermit(ActionTestUtils.assertNoFailureListener(releasable -> {
            releasable.close();
            latch.countDown();
        }), threadPool.generic());

        latch.await();
        assertThat(indexShard.getLocalCheckpoint(), equalTo((long) maxSeqNo));
        closeShards(indexShard);
    }

    public void testPrimaryPromotionRollsGeneration() throws Exception {
        final IndexShard indexShard = newStartedShard(false);

        final long currentTranslogGeneration = getTranslog(indexShard).getGeneration().translogFileGeneration();

        // promote the replica
        final ShardRouting replicaRouting = indexShard.routingEntry();
        final long newPrimaryTerm = indexShard.getPendingPrimaryTerm() + between(1, 10000);
        final ShardRouting primaryRouting = shardRoutingBuilder(
            replicaRouting.shardId(),
            replicaRouting.currentNodeId(),
            true,
            ShardRoutingState.STARTED
        ).withAllocationId(replicaRouting.allocationId()).build();
        indexShard.updateShardState(
            primaryRouting,
            newPrimaryTerm,
            (shard, listener) -> {},
            0L,
            Collections.singleton(primaryRouting.allocationId().getId()),
            new IndexShardRoutingTable.Builder(primaryRouting.shardId()).addShard(primaryRouting).build()
        );

        /*
         * This operation completing means that the delay operation executed as part of increasing the primary term has completed and the
         * translog generation has rolled.
         */
        final CountDownLatch latch = new CountDownLatch(1);
        indexShard.acquirePrimaryOperationPermit(new ActionListener<Releasable>() {
            @Override
            public void onResponse(Releasable releasable) {
                releasable.close();
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                throw new RuntimeException(e);
            }
        }, threadPool.generic());

        latch.await();
        assertThat(getTranslog(indexShard).getGeneration().translogFileGeneration(), equalTo(currentTranslogGeneration + 1));
        assertThat(TestTranslog.getCurrentTerm(getTranslog(indexShard)), equalTo(newPrimaryTerm));

        closeShards(indexShard);
    }

    public void testOperationPermitsOnPrimaryShards() throws Exception {
        final ShardId shardId = new ShardId("test", "_na_", 0);
        final IndexShard indexShard;

        final boolean isPrimaryMode;
        if (randomBoolean()) {
            // relocation target
            final ShardRouting relocationTargetRouting = shardRoutingBuilder(shardId, "local_node", true, ShardRoutingState.INITIALIZING)
                .withRelocatingNodeId("other_node")
                .withRecoverySource(RecoverySource.PeerRecoverySource.INSTANCE)
                .withAllocationId(AllocationId.newRelocation(AllocationId.newInitializing()))
                .build();
            indexShard = newShard(relocationTargetRouting, DiscoveryNodeUtils.create("other_node"));
            assertEquals(0, indexShard.getActiveOperationsCount());
            isPrimaryMode = false;
        } else if (randomBoolean()) {
            // simulate promotion
            indexShard = newStartedShard(false);
            ShardRouting replicaRouting = indexShard.routingEntry();
            ShardRouting primaryRouting = shardRoutingBuilder(
                replicaRouting.shardId(),
                replicaRouting.currentNodeId(),
                true,
                ShardRoutingState.STARTED
            ).withAllocationId(replicaRouting.allocationId()).build();
            final long newPrimaryTerm = indexShard.getPendingPrimaryTerm() + between(1, 1000);
            CountDownLatch latch = new CountDownLatch(1);
            indexShard.updateShardState(primaryRouting, newPrimaryTerm, (shard, listener) -> {
                assertThat(TestTranslog.getCurrentTerm(getTranslog(indexShard)), equalTo(newPrimaryTerm));
                latch.countDown();
            },
                0L,
                Collections.singleton(indexShard.routingEntry().allocationId().getId()),
                new IndexShardRoutingTable.Builder(indexShard.shardId()).addShard(primaryRouting).build()
            );
            latch.await();
            assertThat(indexShard.getActiveOperationsCount(), is(oneOf(0, IndexShard.OPERATIONS_BLOCKED)));
            if (randomBoolean()) {
                assertBusy(() -> assertEquals(0, indexShard.getActiveOperationsCount()));
            }
            isPrimaryMode = true;
        } else {
            indexShard = newStartedShard(true);
            assertEquals(0, indexShard.getActiveOperationsCount());
            isPrimaryMode = true;
        }
        assert indexShard.getReplicationTracker().isPrimaryMode() == isPrimaryMode;
        final long pendingPrimaryTerm = indexShard.getPendingPrimaryTerm();
        if (isPrimaryMode) {
            Releasable operation1 = acquirePrimaryOperationPermitBlockingly(indexShard);
            assertEquals(1, indexShard.getActiveOperationsCount());
            Releasable operation2 = acquirePrimaryOperationPermitBlockingly(indexShard);
            assertEquals(2, indexShard.getActiveOperationsCount());

            Releasables.close(operation1, operation2);
            assertEquals(0, indexShard.getActiveOperationsCount());
        } else {
            indexShard.acquirePrimaryOperationPermit(new ActionListener<>() {
                @Override
                public void onResponse(final Releasable releasable) {
                    throw new AssertionError();
                }

                @Override
                public void onFailure(final Exception e) {
                    assertThat(e, instanceOf(ShardNotInPrimaryModeException.class));
                    assertThat(e, hasToString(containsString("shard is not in primary mode")));
                }
            }, EsExecutors.DIRECT_EXECUTOR_SERVICE);

            final CountDownLatch latch = new CountDownLatch(1);
            indexShard.acquireAllPrimaryOperationsPermits(new ActionListener<>() {
                @Override
                public void onResponse(final Releasable releasable) {
                    throw new AssertionError();
                }

                @Override
                public void onFailure(final Exception e) {
                    assertThat(e, instanceOf(ShardNotInPrimaryModeException.class));
                    assertThat(e, hasToString(containsString("shard is not in primary mode")));
                    latch.countDown();
                }
            }, TimeValue.timeValueSeconds(30));
            latch.await();
        }

        if (Assertions.ENABLED && indexShard.routingEntry().isRelocationTarget() == false) {
            assertThat(
                expectThrows(
                    AssertionError.class,
                    () -> indexShard.acquireReplicaOperationPermit(
                        pendingPrimaryTerm,
                        indexShard.getLastKnownGlobalCheckpoint(),
                        indexShard.getMaxSeqNoOfUpdatesOrDeletes(),
                        new ActionListener<Releasable>() {
                            @Override
                            public void onResponse(Releasable releasable) {
                                fail();
                            }

                            @Override
                            public void onFailure(Exception e) {
                                fail();
                            }
                        },
                        writeExecutor
                    )
                ).getMessage(),
                containsString("in primary mode cannot be a replication target")
            );
        }

        closeShards(indexShard);
    }

    public void testAcquirePrimaryAllOperationsPermits() throws Exception {
        final IndexShard indexShard = newStartedShard(true);
        assertEquals(0, indexShard.getActiveOperationsCount());

        final CountDownLatch allPermitsAcquired = new CountDownLatch(1);

        final Thread[] threads = new Thread[randomIntBetween(2, 5)];
        final List<PlainActionFuture<Releasable>> futures = new ArrayList<>(threads.length);
        final AtomicArray<Tuple<Boolean, Exception>> results = new AtomicArray<>(threads.length);
        final CountDownLatch allOperationsDone = new CountDownLatch(threads.length);

        for (int i = 0; i < threads.length; i++) {
            final int threadId = i;
            final boolean singlePermit = randomBoolean();

            final PlainActionFuture<Releasable> future = new PlainActionFuture<Releasable>() {
                @Override
                public void onResponse(final Releasable releasable) {
                    if (singlePermit) {
                        assertThat(indexShard.getActiveOperationsCount(), greaterThan(0));
                    } else {
                        assertThat(indexShard.getActiveOperationsCount(), equalTo(IndexShard.OPERATIONS_BLOCKED));
                    }
                    releasable.close();
                    super.onResponse(releasable);
                    results.setOnce(threadId, Tuple.tuple(Boolean.TRUE, null));
                    allOperationsDone.countDown();
                }

                @Override
                public void onFailure(final Exception e) {
                    results.setOnce(threadId, Tuple.tuple(Boolean.FALSE, e));
                    allOperationsDone.countDown();
                }
            };
            futures.add(threadId, future);

            threads[threadId] = new Thread(() -> {
                try {
                    allPermitsAcquired.await();
                } catch (final InterruptedException e) {
                    throw new RuntimeException(e);
                }
                if (singlePermit) {
                    indexShard.acquirePrimaryOperationPermit(future, writeExecutor);
                } else {
                    indexShard.acquireAllPrimaryOperationsPermits(future, TimeValue.timeValueHours(1L));
                }
            });
            threads[threadId].start();
        }

        final AtomicBoolean blocked = new AtomicBoolean();
        final CountDownLatch allPermitsTerminated = new CountDownLatch(1);

        final PlainActionFuture<Releasable> futureAllPermits = new PlainActionFuture<Releasable>() {
            @Override
            public void onResponse(final Releasable releasable) {
                try {
                    blocked.set(true);
                    allPermitsAcquired.countDown();
                    super.onResponse(releasable);
                    allPermitsTerminated.await();
                } catch (final InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        };
        indexShard.acquireAllPrimaryOperationsPermits(futureAllPermits, TimeValue.timeValueSeconds(30L));
        allPermitsAcquired.await();
        assertTrue(blocked.get());
        assertEquals(IndexShard.OPERATIONS_BLOCKED, indexShard.getActiveOperationsCount());
        assertTrue("Expected no results, operations are blocked", results.asList().isEmpty());
        futures.forEach(future -> assertFalse(future.isDone()));

        allPermitsTerminated.countDown();

        final Releasable allPermits = futureAllPermits.get();
        assertTrue(futureAllPermits.isDone());

        assertTrue("Expected no results, operations are blocked", results.asList().isEmpty());
        futures.forEach(future -> assertFalse(future.isDone()));

        Releasables.close(allPermits);
        allOperationsDone.await();
        for (Thread thread : threads) {
            thread.join();
        }

        futures.forEach(future -> assertTrue(future.isDone()));
        assertEquals(threads.length, results.asList().size());
        results.asList().forEach(result -> {
            assertTrue(result.v1());
            assertNull(result.v2());
        });

        closeShards(indexShard);
    }

    private Releasable acquirePrimaryOperationPermitBlockingly(IndexShard indexShard) throws ExecutionException, InterruptedException {
        PlainActionFuture<Releasable> fut = new PlainActionFuture<>();
        indexShard.acquirePrimaryOperationPermit(fut, writeExecutor);
        return fut.get();
    }

    private Releasable acquireReplicaOperationPermitBlockingly(IndexShard indexShard, long opPrimaryTerm) throws ExecutionException,
        InterruptedException {
        PlainActionFuture<Releasable> fut = new PlainActionFuture<>();
        indexShard.acquireReplicaOperationPermit(
            opPrimaryTerm,
            indexShard.getLastKnownGlobalCheckpoint(),
            randomNonNegativeLong(),
            fut,
            writeExecutor
        );
        return fut.get();
    }

    public void testOperationPermitOnReplicaShards() throws Exception {
        final ShardId shardId = new ShardId("test", "_na_", 0);
        final IndexShard indexShard;
        final boolean engineClosed;
        switch (randomInt(2)) {
            case 0 -> {
                // started replica
                indexShard = newStartedShard(false);
                engineClosed = false;
            }
            case 1 -> {
                // initializing replica / primary
                final boolean relocating = randomBoolean();
                ShardRouting routing = shardRoutingBuilder(
                    shardId,
                    "local_node",
                    relocating ? randomBoolean() : false,
                    ShardRoutingState.INITIALIZING
                ).withRelocatingNodeId(relocating ? "sourceNode" : null)
                    .withAllocationId(
                        relocating ? AllocationId.newRelocation(AllocationId.newInitializing()) : AllocationId.newInitializing()
                    )
                    .build();
                final DiscoveryNode sourceNode = routing.recoverySource().getType() == RecoverySource.Type.PEER
                    ? DiscoveryNodeUtils.builder("sourceNode").build()
                    : null;
                indexShard = newShard(routing, sourceNode);
                engineClosed = true;
            }
            case 2 -> {
                // relocation source
                indexShard = newStartedShard(true);
                ShardRouting routing = indexShard.routingEntry();
                final ShardRouting newRouting = shardRoutingBuilder(
                    routing.shardId(),
                    routing.currentNodeId(),
                    true,
                    ShardRoutingState.RELOCATING
                ).withRelocatingNodeId("otherNode").withAllocationId(AllocationId.newRelocation(routing.allocationId())).build();
                IndexShardTestCase.updateRoutingEntry(indexShard, newRouting);
                blockingCallRelocated(indexShard, newRouting, (primaryContext, listener) -> listener.onResponse(null));
                engineClosed = false;
            }
            default -> throw new UnsupportedOperationException("get your numbers straight");
        }
        final ShardRouting shardRouting = indexShard.routingEntry();
        logger.info("shard routing to {}", shardRouting);

        assertEquals(0, indexShard.getActiveOperationsCount());
        if (shardRouting.primary() == false && Assertions.ENABLED) {
            AssertionError e = expectThrows(AssertionError.class, () -> indexShard.acquirePrimaryOperationPermit(null, writeExecutor));
            assertThat(e, hasToString(containsString("acquirePrimaryOperationPermit should only be called on primary shard")));

            e = expectThrows(
                AssertionError.class,
                () -> indexShard.acquireAllPrimaryOperationsPermits(null, TimeValue.timeValueSeconds(30L))
            );
            assertThat(e, hasToString(containsString("acquireAllPrimaryOperationsPermits should only be called on primary shard")));
        }

        final long primaryTerm = indexShard.getPendingPrimaryTerm();
        final long translogGen = engineClosed ? -1 : getTranslog(indexShard).getGeneration().translogFileGeneration();

        final Releasable operation1;
        final Releasable operation2;
        if (engineClosed == false) {
            operation1 = acquireReplicaOperationPermitBlockingly(indexShard, primaryTerm);
            assertEquals(1, indexShard.getActiveOperationsCount());
            operation2 = acquireReplicaOperationPermitBlockingly(indexShard, primaryTerm);
            assertEquals(2, indexShard.getActiveOperationsCount());
        } else {
            operation1 = null;
            operation2 = null;
        }

        {
            final AtomicBoolean onResponse = new AtomicBoolean();
            final AtomicReference<Exception> onFailure = new AtomicReference<>();
            final CyclicBarrier barrier = new CyclicBarrier(2);
            final long newPrimaryTerm = primaryTerm + 1 + randomInt(20);
            if (engineClosed == false) {
                assertThat(indexShard.getLocalCheckpoint(), equalTo(SequenceNumbers.NO_OPS_PERFORMED));
                assertThat(indexShard.getLastKnownGlobalCheckpoint(), equalTo(SequenceNumbers.NO_OPS_PERFORMED));
            }
            final long newGlobalCheckPoint;
            if (engineClosed || randomBoolean()) {
                newGlobalCheckPoint = SequenceNumbers.NO_OPS_PERFORMED;
            } else {
                long localCheckPoint = indexShard.getLastKnownGlobalCheckpoint() + randomInt(100);
                // advance local checkpoint
                for (int i = 0; i <= localCheckPoint; i++) {
                    indexShard.markSeqNoAsNoop(i, indexShard.getOperationPrimaryTerm(), "dummy doc");
                }
                indexShard.sync(); // advance local checkpoint
                newGlobalCheckPoint = randomIntBetween((int) indexShard.getLastKnownGlobalCheckpoint(), (int) localCheckPoint);
            }
            final long expectedLocalCheckpoint;
            if (newGlobalCheckPoint == UNASSIGNED_SEQ_NO) {
                expectedLocalCheckpoint = SequenceNumbers.NO_OPS_PERFORMED;
            } else {
                expectedLocalCheckpoint = newGlobalCheckPoint;
            }
            // but you can not increment with a new primary term until the operations on the older primary term complete
            final Thread thread = new Thread(() -> {
                try {
                    barrier.await();
                } catch (final BrokenBarrierException | InterruptedException e) {
                    throw new RuntimeException(e);
                }
                ActionListener<Releasable> listener = new ActionListener<Releasable>() {
                    @Override
                    public void onResponse(Releasable releasable) {
                        assertThat(indexShard.getPendingPrimaryTerm(), equalTo(newPrimaryTerm));
                        assertThat(TestTranslog.getCurrentTerm(getTranslog(indexShard)), equalTo(newPrimaryTerm));
                        assertThat(indexShard.getLocalCheckpoint(), equalTo(expectedLocalCheckpoint));
                        assertThat(indexShard.getLastKnownGlobalCheckpoint(), equalTo(newGlobalCheckPoint));
                        onResponse.set(true);
                        releasable.close();
                        finish();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        onFailure.set(e);
                        finish();
                    }

                    private void finish() {
                        try {
                            barrier.await();
                        } catch (final BrokenBarrierException | InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                    }
                };
                try {
                    randomReplicaOperationPermitAcquisition(
                        indexShard,
                        newPrimaryTerm,
                        newGlobalCheckPoint,
                        randomNonNegativeLong(),
                        listener
                    );
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            });
            thread.start();
            barrier.await();
            if (indexShard.state() == IndexShardState.CREATED || indexShard.state() == IndexShardState.RECOVERING) {
                barrier.await();
                assertThat(indexShard.getPendingPrimaryTerm(), equalTo(primaryTerm));
                assertFalse(onResponse.get());
                assertThat(onFailure.get(), instanceOf(IndexShardNotStartedException.class));
                Releasables.close(operation1);
                Releasables.close(operation2);
            } else {
                // our operation should be blocked until the previous operations complete
                assertFalse(onResponse.get());
                assertNull(onFailure.get());
                assertThat(indexShard.getOperationPrimaryTerm(), equalTo(primaryTerm));
                assertThat(TestTranslog.getCurrentTerm(getTranslog(indexShard)), equalTo(primaryTerm));
                Releasables.close(operation1);
                // our operation should still be blocked
                assertFalse(onResponse.get());
                assertNull(onFailure.get());
                assertThat(indexShard.getOperationPrimaryTerm(), equalTo(primaryTerm));
                assertThat(TestTranslog.getCurrentTerm(getTranslog(indexShard)), equalTo(primaryTerm));
                Releasables.close(operation2);
                barrier.await();
                // now lock acquisition should have succeeded
                assertThat(indexShard.getOperationPrimaryTerm(), equalTo(newPrimaryTerm));
                assertThat(indexShard.getPendingPrimaryTerm(), equalTo(newPrimaryTerm));
                assertThat(TestTranslog.getCurrentTerm(getTranslog(indexShard)), equalTo(newPrimaryTerm));
                if (engineClosed) {
                    assertFalse(onResponse.get());
                    assertThat(onFailure.get(), instanceOf(AlreadyClosedException.class));
                } else {
                    assertTrue(onResponse.get());
                    assertNull(onFailure.get());
                    assertThat(
                        getTranslog(indexShard).getGeneration().translogFileGeneration(),
                        // if rollback happens we roll translog twice: one when we flush a commit before opening a read-only engine
                        // and one after replaying translog (upto the global checkpoint); otherwise we roll translog once.
                        either(equalTo(translogGen + 1)).or(equalTo(translogGen + 2))
                    );
                    assertThat(indexShard.getLocalCheckpoint(), equalTo(expectedLocalCheckpoint));
                    assertThat(indexShard.getLastKnownGlobalCheckpoint(), equalTo(newGlobalCheckPoint));
                }
            }
            thread.join();
            assertEquals(0, indexShard.getActiveOperationsCount());
        }

        {
            final CountDownLatch latch = new CountDownLatch(1);
            final AtomicBoolean onResponse = new AtomicBoolean();
            final AtomicBoolean onFailure = new AtomicBoolean();
            final AtomicReference<Exception> onFailureException = new AtomicReference<>();
            ActionListener<Releasable> onLockAcquired = new ActionListener<Releasable>() {
                @Override
                public void onResponse(Releasable releasable) {
                    onResponse.set(true);
                    latch.countDown();
                }

                @Override
                public void onFailure(Exception e) {
                    onFailure.set(true);
                    onFailureException.set(e);
                    latch.countDown();
                }
            };

            final long oldPrimaryTerm = indexShard.getPendingPrimaryTerm() - 1;
            randomReplicaOperationPermitAcquisition(
                indexShard,
                oldPrimaryTerm,
                indexShard.getLastKnownGlobalCheckpoint(),
                randomNonNegativeLong(),
                onLockAcquired
            );
            latch.await();
            assertFalse(onResponse.get());
            assertTrue(onFailure.get());
            assertThat(onFailureException.get(), instanceOf(IllegalStateException.class));
            assertThat(onFailureException.get(), hasToString(containsString("operation primary term [" + oldPrimaryTerm + "] is too old")));
        }

        closeShard(indexShard, false); // skip asserting translog and Lucene as we rolled back Lucene but did not execute resync
    }

    public void testAcquireReplicaPermitAdvanceMaxSeqNoOfUpdates() throws Exception {
        IndexShard replica = newStartedShard(false);
        assertThat(replica.getMaxSeqNoOfUpdatesOrDeletes(), equalTo(SequenceNumbers.NO_OPS_PERFORMED));
        long currentMaxSeqNoOfUpdates = randomLongBetween(SequenceNumbers.NO_OPS_PERFORMED, Long.MAX_VALUE);
        replica.advanceMaxSeqNoOfUpdatesOrDeletes(currentMaxSeqNoOfUpdates);

        long newMaxSeqNoOfUpdates = randomLongBetween(SequenceNumbers.NO_OPS_PERFORMED, Long.MAX_VALUE);
        PlainActionFuture<Releasable> fut = new PlainActionFuture<>();
        randomReplicaOperationPermitAcquisition(
            replica,
            replica.getOperationPrimaryTerm(),
            replica.getLastKnownGlobalCheckpoint(),
            newMaxSeqNoOfUpdates,
            fut
        );
        try (Releasable ignored = fut.actionGet()) {
            assertThat(replica.getMaxSeqNoOfUpdatesOrDeletes(), equalTo(Math.max(currentMaxSeqNoOfUpdates, newMaxSeqNoOfUpdates)));
        }
        closeShards(replica);
    }

    public void testGlobalCheckpointSync() throws IOException {
        // create the primary shard with a callback that sets a boolean when the global checkpoint sync is invoked
        final ShardId shardId = new ShardId("index", "_na_", 0);
        final ShardRouting shardRouting = shardRoutingBuilder(shardId, randomAlphaOfLength(8), true, ShardRoutingState.INITIALIZING)
            .withRecoverySource(RecoverySource.EmptyStoreRecoverySource.INSTANCE)
            .build();
        final Settings settings = indexSettings(IndexVersion.current(), 1, 2).build();
        final IndexMetadata.Builder indexMetadata = IndexMetadata.builder(shardRouting.getIndexName()).settings(settings).primaryTerm(0, 1);
        final AtomicBoolean synced = new AtomicBoolean();
        final IndexShard primaryShard = newShard(
            shardRouting,
            null,
            indexMetadata.build(),
            null,
            new InternalEngineFactory(),
            ignoredShardId -> synced.set(true),
            RetentionLeaseSyncer.EMPTY
        );
        // add a replica
        recoverShardFromStore(primaryShard);
        final IndexShard replicaShard = newShard(shardId, false);
        recoverReplica(replicaShard, primaryShard, true);
        final int maxSeqNo = randomIntBetween(0, 128);
        for (int i = 0; i <= maxSeqNo; i++) {
            EngineTestCase.generateNewSeqNo(primaryShard.getEngine());
        }
        final long checkpoint = rarely() ? maxSeqNo - scaledRandomIntBetween(0, maxSeqNo) : maxSeqNo;

        // set up local checkpoints on the shard copies
        primaryShard.updateLocalCheckpointForShard(shardRouting.allocationId().getId(), checkpoint);
        final int replicaLocalCheckpoint = randomIntBetween(0, Math.toIntExact(checkpoint));
        final String replicaAllocationId = replicaShard.routingEntry().allocationId().getId();
        primaryShard.updateLocalCheckpointForShard(replicaAllocationId, replicaLocalCheckpoint);

        // initialize the local knowledge on the primary of the persisted global checkpoint on the replica shard
        final int replicaGlobalCheckpoint = randomIntBetween(
            Math.toIntExact(SequenceNumbers.NO_OPS_PERFORMED),
            Math.toIntExact(primaryShard.getLastKnownGlobalCheckpoint())
        );
        primaryShard.updateGlobalCheckpointForShard(replicaAllocationId, replicaGlobalCheckpoint);

        // initialize the local knowledge on the primary of the persisted global checkpoint on the primary
        primaryShard.updateGlobalCheckpointForShard(shardRouting.allocationId().getId(), primaryShard.getLastKnownGlobalCheckpoint());

        // simulate a background maybe sync; it should only run if the knowledge on the replica of the global checkpoint lags the primary
        primaryShard.maybeSyncGlobalCheckpoint("test");
        assertThat(
            synced.get(),
            equalTo(maxSeqNo == primaryShard.getLastKnownGlobalCheckpoint() && (replicaGlobalCheckpoint < checkpoint))
        );

        // simulate that the background sync advanced the global checkpoint on the replica
        primaryShard.updateGlobalCheckpointForShard(replicaAllocationId, primaryShard.getLastKnownGlobalCheckpoint());

        // reset our boolean so that we can assert after another simulated maybe sync
        synced.set(false);

        primaryShard.maybeSyncGlobalCheckpoint("test");

        // this time there should not be a sync since all the replica copies are caught up with the primary
        assertFalse(synced.get());

        closeShards(replicaShard, primaryShard);
    }

    public void testClosedIndicesSkipSyncGlobalCheckpoint() throws Exception {
        ShardId shardId = new ShardId("index", "_na_", 0);
        IndexMetadata.Builder indexMetadata = IndexMetadata.builder("index")
            .settings(indexSettings(IndexVersion.current(), 1, 2))
            .state(IndexMetadata.State.CLOSE)
            .primaryTerm(0, 1);
        ShardRouting shardRouting = shardRoutingBuilder(shardId, randomAlphaOfLength(8), true, ShardRoutingState.INITIALIZING)
            .withRecoverySource(RecoverySource.EmptyStoreRecoverySource.INSTANCE)
            .build();
        AtomicBoolean synced = new AtomicBoolean();
        IndexShard primaryShard = newShard(
            shardRouting,
            null,
            indexMetadata.build(),
            null,
            new InternalEngineFactory(),
            ignoredShardId -> synced.set(true),
            RetentionLeaseSyncer.EMPTY
        );
        recoverShardFromStore(primaryShard);
        IndexShard replicaShard = newShard(shardId, false);
        recoverReplica(replicaShard, primaryShard, true);
        int numDocs = between(1, 10);
        for (int i = 0; i < numDocs; i++) {
            indexDoc(primaryShard, "_doc", Integer.toString(i));
        }
        assertThat(primaryShard.getLocalCheckpoint(), equalTo(numDocs - 1L));
        primaryShard.updateLocalCheckpointForShard(replicaShard.shardRouting.allocationId().getId(), primaryShard.getLocalCheckpoint());
        long globalCheckpointOnReplica = randomLongBetween(SequenceNumbers.NO_OPS_PERFORMED, primaryShard.getLocalCheckpoint());
        primaryShard.updateGlobalCheckpointForShard(replicaShard.shardRouting.allocationId().getId(), globalCheckpointOnReplica);
        primaryShard.maybeSyncGlobalCheckpoint("test");
        assertFalse("closed indices should skip global checkpoint sync", synced.get());
        closeShards(primaryShard, replicaShard);
    }

    public void testRestoreLocalHistoryFromTranslogOnPromotion() throws IOException, InterruptedException {
        final IndexShard indexShard = newStartedShard(false);
        final int operations = randomBoolean() ? scaledRandomIntBetween(0, 1024) : 1024 - scaledRandomIntBetween(0, 1024);
        indexOnReplicaWithGaps(indexShard, operations, Math.toIntExact(SequenceNumbers.NO_OPS_PERFORMED));

        final long maxSeqNo = indexShard.seqNoStats().getMaxSeqNo();
        final long globalCheckpointOnReplica = randomLongBetween(UNASSIGNED_SEQ_NO, indexShard.getLocalCheckpoint());
        indexShard.updateGlobalCheckpointOnReplica(globalCheckpointOnReplica, "test");

        final long globalCheckpoint = randomLongBetween(UNASSIGNED_SEQ_NO, indexShard.getLocalCheckpoint());
        final long maxSeqNoOfUpdatesOrDeletes = randomLongBetween(SequenceNumbers.NO_OPS_PERFORMED, maxSeqNo);
        final long maxSeqNoOfUpdatesOrDeletesBeforeRollback = indexShard.getMaxSeqNoOfUpdatesOrDeletes();
        final Set<String> docsBeforeRollback = getShardDocIDs(indexShard);
        final CountDownLatch latch = new CountDownLatch(1);
        randomReplicaOperationPermitAcquisition(
            indexShard,
            indexShard.getPendingPrimaryTerm() + 1,
            globalCheckpoint,
            maxSeqNoOfUpdatesOrDeletes,
            new ActionListener<>() {
                @Override
                public void onResponse(Releasable releasable) {
                    releasable.close();
                    latch.countDown();
                }

                @Override
                public void onFailure(Exception e) {

                }
            }
        );

        latch.await();
        long globalCheckpointOnPromotedReplica = Math.max(globalCheckpointOnReplica, globalCheckpoint);
        long expectedMaxSeqNoOfUpdatesOrDeletes = globalCheckpointOnPromotedReplica < maxSeqNo
            ? maxSeqNo
            : Math.max(maxSeqNoOfUpdatesOrDeletesBeforeRollback, maxSeqNoOfUpdatesOrDeletes);
        assertThat(indexShard.getMaxSeqNoOfUpdatesOrDeletes(), equalTo(expectedMaxSeqNoOfUpdatesOrDeletes));
        final ShardRouting newRouting = indexShard.routingEntry().moveActiveReplicaToPrimary();
        final CountDownLatch resyncLatch = new CountDownLatch(1);
        indexShard.updateShardState(
            newRouting,
            indexShard.getPendingPrimaryTerm() + 1,
            (s, r) -> resyncLatch.countDown(),
            1L,
            Collections.singleton(newRouting.allocationId().getId()),
            new IndexShardRoutingTable.Builder(newRouting.shardId()).addShard(newRouting).build()
        );
        resyncLatch.await();
        assertThat(indexShard.getLocalCheckpoint(), equalTo(maxSeqNo));
        assertThat(indexShard.seqNoStats().getMaxSeqNo(), equalTo(maxSeqNo));
        assertThat(getShardDocIDs(indexShard), equalTo(docsBeforeRollback));
        assertThat(indexShard.getMaxSeqNoOfUpdatesOrDeletes(), equalTo(expectedMaxSeqNoOfUpdatesOrDeletes));
        closeShard(indexShard, false);
    }

    public void testRollbackReplicaEngineOnPromotion() throws IOException, InterruptedException {
        final IndexShard indexShard = newStartedShard(false);

        // most of the time this is large enough that most of the time there will be at least one gap
        final int operations = 1024 - scaledRandomIntBetween(0, 1024);
        indexOnReplicaWithGaps(indexShard, operations, Math.toIntExact(SequenceNumbers.NO_OPS_PERFORMED));

        final long globalCheckpointOnReplica = randomLongBetween(UNASSIGNED_SEQ_NO, indexShard.getLocalCheckpoint());
        indexShard.updateGlobalCheckpointOnReplica(globalCheckpointOnReplica, "test");
        final long globalCheckpoint = randomLongBetween(UNASSIGNED_SEQ_NO, indexShard.getLocalCheckpoint());
        Set<String> docsBelowGlobalCheckpoint = getShardDocIDs(indexShard).stream()
            .filter(id -> Long.parseLong(id) <= Math.max(globalCheckpointOnReplica, globalCheckpoint))
            .collect(Collectors.toSet());
        final CountDownLatch latch = new CountDownLatch(1);
        final boolean shouldRollback = Math.max(globalCheckpoint, globalCheckpointOnReplica) < indexShard.seqNoStats().getMaxSeqNo()
            && indexShard.seqNoStats().getMaxSeqNo() != SequenceNumbers.NO_OPS_PERFORMED;
        final Engine beforeRollbackEngine = indexShard.getEngine();
        final long newMaxSeqNoOfUpdates = randomLongBetween(indexShard.getMaxSeqNoOfUpdatesOrDeletes(), Long.MAX_VALUE);
        randomReplicaOperationPermitAcquisition(
            indexShard,
            indexShard.getPendingPrimaryTerm() + 1,
            globalCheckpoint,
            newMaxSeqNoOfUpdates,
            new ActionListener<Releasable>() {
                @Override
                public void onResponse(final Releasable releasable) {
                    releasable.close();
                    latch.countDown();
                }

                @Override
                public void onFailure(final Exception e) {

                }
            }
        );

        latch.await();
        if (globalCheckpointOnReplica == UNASSIGNED_SEQ_NO && globalCheckpoint == UNASSIGNED_SEQ_NO) {
            assertThat(indexShard.getLocalCheckpoint(), equalTo(SequenceNumbers.NO_OPS_PERFORMED));
        } else {
            assertThat(indexShard.getLocalCheckpoint(), equalTo(Math.max(globalCheckpoint, globalCheckpointOnReplica)));
        }
        assertThat(getShardDocIDs(indexShard), equalTo(docsBelowGlobalCheckpoint));
        if (shouldRollback) {
            assertThat(indexShard.getEngine(), not(sameInstance(beforeRollbackEngine)));
        } else {
            assertThat(indexShard.getEngine(), sameInstance(beforeRollbackEngine));
        }
        assertThat(indexShard.getMaxSeqNoOfUpdatesOrDeletes(), equalTo(newMaxSeqNoOfUpdates));
        // ensure that after the local checkpoint throw back and indexing again, the local checkpoint advances
        final Result result = indexOnReplicaWithGaps(indexShard, operations, Math.toIntExact(indexShard.getLocalCheckpoint()));
        assertThat(indexShard.getLocalCheckpoint(), equalTo((long) result.localCheckpoint));
        closeShard(indexShard, false);
    }

    public void testConcurrentTermIncreaseOnReplicaShard() throws BrokenBarrierException, InterruptedException, IOException {
        final IndexShard indexShard = newStartedShard(false);

        final CyclicBarrier barrier = new CyclicBarrier(3);
        final CountDownLatch latch = new CountDownLatch(2);

        final long primaryTerm = indexShard.getPendingPrimaryTerm();
        final AtomicLong counter = new AtomicLong();
        final AtomicReference<Exception> onFailure = new AtomicReference<>();

        final LongFunction<Runnable> function = increment -> () -> {
            assert increment > 0;
            try {
                barrier.await();
            } catch (final BrokenBarrierException | InterruptedException e) {
                throw new RuntimeException(e);
            }
            indexShard.acquireReplicaOperationPermit(
                primaryTerm + increment,
                indexShard.getLastKnownGlobalCheckpoint(),
                randomNonNegativeLong(),
                new ActionListener<Releasable>() {
                    @Override
                    public void onResponse(Releasable releasable) {
                        counter.incrementAndGet();
                        assertThat(indexShard.getOperationPrimaryTerm(), equalTo(primaryTerm + increment));
                        latch.countDown();
                        releasable.close();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        onFailure.set(e);
                        latch.countDown();
                    }
                },
                writeExecutor
            );
        };

        final long firstIncrement = 1 + (randomBoolean() ? 0 : 1);
        final long secondIncrement = 1 + (randomBoolean() ? 0 : 1);
        final Thread first = new Thread(function.apply(firstIncrement));
        final Thread second = new Thread(function.apply(secondIncrement));

        first.start();
        second.start();

        // the two threads synchronize attempting to acquire an operation permit
        barrier.await();

        // we wait for both operations to complete
        latch.await();

        first.join();
        second.join();

        final Exception e;
        if ((e = onFailure.get()) != null) {
            /*
             * If one thread tried to set the primary term to a higher value than the other thread and the thread with the higher term won
             * the race, then the other thread lost the race and only one operation should have been executed.
             */
            assertThat(e, instanceOf(IllegalStateException.class));
            assertThat(e, hasToString(matchesRegex(".*operation primary term \\[\\d+\\] is too old.*")));
            assertThat(counter.get(), equalTo(1L));
        } else {
            assertThat(counter.get(), equalTo(2L));
        }

        assertThat(indexShard.getPendingPrimaryTerm(), equalTo(primaryTerm + Math.max(firstIncrement, secondIncrement)));
        assertThat(indexShard.getOperationPrimaryTerm(), equalTo(indexShard.getPendingPrimaryTerm()));

        closeShards(indexShard);
    }

    /***
     * test one can snapshot the store at various lifecycle stages
     */
    public void testSnapshotStore() throws IOException {
        final IndexShard shard = newStartedShard(true);
        indexDoc(shard, "_doc", "0");
        flushShard(shard);

        final IndexShard newShard = reinitShard(shard);

        Store.MetadataSnapshot snapshot = newShard.snapshotStoreMetadata();
        assertThat(snapshot.getSegmentsFile().name(), equalTo("segments_3"));

        newShard.markAsRecovering("store");

        snapshot = newShard.snapshotStoreMetadata();
        assertThat(snapshot.getSegmentsFile().name(), equalTo("segments_3"));

        recoverFromStore(newShard);

        snapshot = newShard.snapshotStoreMetadata();
        assertThat(snapshot.getSegmentsFile().name(), equalTo("segments_3"));

        IndexShardTestCase.updateRoutingEntry(
            newShard,
            newShard.routingEntry().moveToStarted(ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE)
        );

        snapshot = newShard.snapshotStoreMetadata();
        assertThat(snapshot.getSegmentsFile().name(), equalTo("segments_3"));

        closeShardNoCheck(newShard);

        snapshot = newShard.snapshotStoreMetadata();
        assertThat(snapshot.getSegmentsFile().name(), equalTo("segments_3"));

        closeShards(newShard);
    }

    public void testAsyncFsync() throws Exception {
        IndexShard shard = newStartedShard();
        Semaphore semaphore = new Semaphore(Integer.MAX_VALUE);
        try (var operationPermit = getOperationPermit(shard)) {
            Thread[] thread = new Thread[randomIntBetween(3, 5)];
            CountDownLatch latch = new CountDownLatch(thread.length);
            for (int i = 0; i < thread.length; i++) {
                thread[i] = new Thread() {
                    @Override
                    public void run() {
                        try {
                            latch.countDown();
                            latch.await();
                            for (int i = 0; i < 10000; i++) {
                                semaphore.acquire();
                                shard.syncAfterWrite(
                                    new Translog.Location(randomLong(), randomLong(), randomInt()),
                                    e -> semaphore.release()
                                );
                            }
                        } catch (Exception ex) {
                            throw new RuntimeException(ex);
                        }
                    }
                };
                thread[i].start();
            }

            for (int i = 0; i < thread.length; i++) {
                thread[i].join();
            }
        }
        safeAcquire(Integer.MAX_VALUE, semaphore);

        closeShards(shard);
    }

    public void testAsyncPersistGlobalCheckpointSync() throws InterruptedException, IOException {
        final ShardId shardId = new ShardId("index", "_na_", 0);
        final ShardRouting shardRouting = shardRoutingBuilder(shardId, randomAlphaOfLength(8), true, ShardRoutingState.INITIALIZING)
            .withRecoverySource(RecoverySource.EmptyStoreRecoverySource.INSTANCE)
            .build();
        final Settings settings = indexSettings(IndexVersion.current(), 1, 2).build();
        final IndexMetadata.Builder indexMetadata = IndexMetadata.builder(shardRouting.getIndexName()).settings(settings).primaryTerm(0, 1);
        IndexShard shard = newShard(
            shardRouting,
            null,
            indexMetadata.build(),
            null,
            new InternalEngineFactory(),
            ignoredShardId -> {},
            RetentionLeaseSyncer.EMPTY
        );
        recoverShardFromStore(shard);

        final int maxSeqNo = randomIntBetween(0, 128);
        for (int i = 0; i <= maxSeqNo; i++) {
            EngineTestCase.generateNewSeqNo(shard.getEngine());
        }
        final long checkpoint = rarely() ? maxSeqNo - scaledRandomIntBetween(0, maxSeqNo) : maxSeqNo;
        shard.updateLocalCheckpointForShard(shardRouting.allocationId().getId(), checkpoint);
        shard.updateGlobalCheckpointForShard(shard.routingEntry().allocationId().getId(), shard.getLocalCheckpoint());

        Semaphore semaphore = new Semaphore(Integer.MAX_VALUE);
        Thread[] thread = new Thread[randomIntBetween(3, 5)];
        CountDownLatch latch = new CountDownLatch(thread.length);
        for (int i = 0; i < thread.length; i++) {
            thread[i] = new Thread() {
                @Override
                public void run() {
                    try {
                        latch.countDown();
                        latch.await();
                        for (int i = 0; i < 10000; i++) {
                            semaphore.acquire();
                            shard.syncGlobalCheckpoint(
                                randomLongBetween(0, shard.getLastKnownGlobalCheckpoint()),
                                (ex) -> semaphore.release()
                            );
                        }
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                }
            };
            thread[i].start();
        }

        for (int i = 0; i < thread.length; i++) {
            thread[i].join();
        }
        safeAcquire(Integer.MAX_VALUE, semaphore);
        assertEquals(shard.getLastKnownGlobalCheckpoint(), shard.getLastSyncedGlobalCheckpoint());

        closeShards(shard);
    }

    public void testShardStats() throws IOException {

        IndexShard shard = newStartedShard();
        ShardStats stats = new ShardStats(
            shard.routingEntry(),
            shard.shardPath(),
            CommonStats.getShardLevelStats(new IndicesQueryCache(Settings.EMPTY), shard, new CommonStatsFlags(), () -> 0L),
            shard.commitStats(),
            shard.seqNoStats(),
            shard.getRetentionLeaseStats(),
            shard.isSearchIdle(),
            shard.searchIdleTime()
        );
        assertEquals(shard.shardPath().getRootDataPath().toString(), stats.getDataPath());
        assertEquals(shard.shardPath().getRootStatePath().toString(), stats.getStatePath());
        assertEquals(shard.shardPath().isCustomDataPath(), stats.isCustomDataPath());

        // try to serialize it to ensure values survive the serialization
        BytesStreamOutput out = new BytesStreamOutput();
        stats.writeTo(out);
        StreamInput in = out.bytes().streamInput();
        stats = new ShardStats(in);

        XContentBuilder builder = jsonBuilder();
        builder.startObject();
        stats.toXContent(builder, EMPTY_PARAMS);
        builder.endObject();
        String xContent = Strings.toString(builder);
        StringBuilder expectedSubSequence = new StringBuilder("\"shard_path\":{\"state_path\":\"");
        expectedSubSequence.append(shard.shardPath().getRootStatePath().toString());
        expectedSubSequence.append("\",\"data_path\":\"");
        expectedSubSequence.append(shard.shardPath().getRootDataPath().toString());
        expectedSubSequence.append("\",\"is_custom_data_path\":").append(shard.shardPath().isCustomDataPath()).append("}");
        if (Constants.WINDOWS) {
            // Some path weirdness on windows
        } else {
            assertTrue(xContent.contains(expectedSubSequence));
        }
        closeShards(shard);
    }

    public void testShardStatsWithFailures() throws IOException {
        allowShardFailures();
        final ShardId shardId = new ShardId("index", "_na_", 0);
        final ShardRouting shardRouting = shardRoutingBuilder(shardId, "node", true, ShardRoutingState.INITIALIZING).withRecoverySource(
            RecoverySource.EmptyStoreRecoverySource.INSTANCE
        ).build();
        final NodeEnvironment.DataPath dataPath = new NodeEnvironment.DataPath(createTempDir());

        ShardPath shardPath = new ShardPath(false, dataPath.resolve(shardId), dataPath.resolve(shardId), shardId);
        Settings settings = indexSettings(IndexVersion.current(), 1, 0).build();
        IndexMetadata metadata = IndexMetadata.builder(shardRouting.getIndexName()).settings(settings).primaryTerm(0, 1).build();

        // Override two Directory methods to make them fail at our will
        // We use AtomicReference here to inject failure in the middle of the test not immediately
        // We use Supplier<IOException> instead of IOException to produce meaningful stacktrace
        // (remember stack trace is filled when exception is instantiated)
        AtomicReference<Supplier<IOException>> exceptionToThrow = new AtomicReference<>();
        AtomicBoolean throwWhenMarkingStoreCorrupted = new AtomicBoolean(false);
        Directory directory = new FilterDirectory(newFSDirectory(shardPath.resolveIndex())) {
            // fileLength method is called during storeStats try block
            // it's not called when store is marked as corrupted
            @Override
            public long fileLength(String name) throws IOException {
                Supplier<IOException> ex = exceptionToThrow.get();
                if (ex == null) {
                    return super.fileLength(name);
                } else {
                    throw ex.get();
                }
            }

            // listAll method is called when marking store as corrupted
            @Override
            public String[] listAll() throws IOException {
                Supplier<IOException> ex = exceptionToThrow.get();
                if (throwWhenMarkingStoreCorrupted.get() && ex != null) {
                    throw ex.get();
                } else {
                    return super.listAll();
                }
            }
        };

        try (Store store = createStore(shardId, new IndexSettings(metadata, Settings.EMPTY), directory)) {
            IndexShard shard = newShard(
                shardRouting,
                null,
                shardPath,
                metadata,
                i -> store,
                null,
                new InternalEngineFactory(),
                NOOP_GCP_SYNCER,
                RetentionLeaseSyncer.EMPTY,
                IndexEventListener.NOOP
            );
            AtomicBoolean failureCallbackTriggered = new AtomicBoolean(false);
            shard.addShardFailureCallback((ig) -> failureCallbackTriggered.set(true));

            recoverShardFromStore(shard);

            final boolean corruptIndexException = randomBoolean();

            if (corruptIndexException) {
                exceptionToThrow.set(() -> new CorruptIndexException("Test CorruptIndexException", "Test resource"));
                throwWhenMarkingStoreCorrupted.set(randomBoolean());
            } else {
                exceptionToThrow.set(() -> new IOException("Test IOException"));
            }
            ElasticsearchException e = expectThrows(ElasticsearchException.class, shard::storeStats);
            assertTrue(failureCallbackTriggered.get());

            if (corruptIndexException && throwWhenMarkingStoreCorrupted.get() == false) {
                assertTrue(store.isMarkedCorrupted());
            }
        }
    }

    /**
     * Lucene fails to sync the files of a new commit during the flush the engine runs itself after a force merge. The failure must be
     * counted. A failed commit fails the engine, so a later flush is rejected up front and must not count the same incident again.
     */
    public void testRealLuceneCommitFailureInEngineInternalFlushIsCountedOnce() throws IOException {
        allowShardFailures();
        AtomicBoolean failSync = new AtomicBoolean();
        IndexShard shard = newStartedShardWithDirectory(directory -> new FilterDirectory(directory) {
            @Override
            public void sync(Collection<String> names) throws IOException {
                if (failSync.get()) {
                    throw new IOException("simulated disk failure on sync");
                }
                super.sync(names);
            }
        });
        indexDoc(shard, "_doc", "1");
        failSync.set(true);

        Exception failure = expectThrows(
            FlushFailedEngineException.class,
            () -> shard.forceMerge(new ForceMergeRequest().maxNumSegments(1).flush(true))
        );
        assertThat(ExceptionsHelper.unwrap(failure, IOException.class).getMessage(), equalTo("simulated disk failure on sync"));
        assertFlushFailureCount(1L);

        assertThat(flushFailure(shard), instanceOf(AlreadyClosedException.class));
        assertFlushFailureCount(1L);
        IOUtils.close(() -> closeShardNoCheck(shard), shard.store());
    }

    /**
     * Lucene fails to write a new segment during a shard flush. The failure must be counted. A failed commit fails the engine, so a
     * later flush is rejected up front and must not count the same incident again.
     */
    public void testRealLuceneSegmentWriteFailureInShardFlushIsCountedOnce() throws IOException {
        allowShardFailures();
        AtomicBoolean failSegmentWrites = new AtomicBoolean();
        IndexShard shard = newStartedShardWithDirectory(directory -> new FilterDirectory(directory) {
            @Override
            public IndexOutput createOutput(String name, IOContext context) throws IOException {
                if (failSegmentWrites.get() && name.startsWith("_")) {
                    throw new IOException("simulated disk failure writing [" + name + "]");
                }
                return super.createOutput(name, context);
            }
        });
        indexDoc(shard, "_doc", "1");
        failSegmentWrites.set(true);

        Exception failure = flushFailure(shard);
        assertThat(failure, instanceOf(FlushFailedEngineException.class));
        assertThat(ExceptionsHelper.unwrap(failure, IOException.class).getMessage(), startsWith("simulated disk failure writing"));
        assertFlushFailureCount(1L);
        assertThat(flushFailureMeasurements().getLast().attributes().get(MetricAttributes.ERROR_TYPE), equalTo("IOException"));

        assertThat(flushFailure(shard), instanceOf(AlreadyClosedException.class));
        assertFlushFailureCount(1L);
        IOUtils.close(() -> closeShardNoCheck(shard), shard.store());
    }

    /**
     * Starts a primary shard on a real file system directory, wrapped by the given function so that tests can make Lucene fail.
     */
    private IndexShard newStartedShardWithDirectory(Function<Directory, Directory> directoryWrapper) throws IOException {
        final ShardId shardId = new ShardId("index", "_na_", 0);
        final ShardRouting shardRouting = shardRoutingBuilder(shardId, "node", true, ShardRoutingState.INITIALIZING).withRecoverySource(
            RecoverySource.EmptyStoreRecoverySource.INSTANCE
        ).build();
        final NodeEnvironment.DataPath dataPath = new NodeEnvironment.DataPath(createTempDir());
        final ShardPath shardPath = new ShardPath(false, dataPath.resolve(shardId), dataPath.resolve(shardId), shardId);
        final Settings settings = indexSettings(IndexVersion.current(), 1, 0).build();
        final IndexMetadata metadata = IndexMetadata.builder(shardRouting.getIndexName()).settings(settings).primaryTerm(0, 1).build();
        final Store store = createStore(
            shardId,
            new IndexSettings(metadata, Settings.EMPTY),
            directoryWrapper.apply(newFSDirectory(shardPath.resolveIndex()))
        );
        final IndexShard shard = newShard(
            shardRouting,
            null,
            shardPath,
            metadata,
            i -> store,
            null,
            new InternalEngineFactory(),
            NOOP_GCP_SYNCER,
            RetentionLeaseSyncer.EMPTY,
            IndexEventListener.NOOP
        );
        recoverShardFromStore(shard);
        return shard;
    }

    public void testFlushOnClosedShardIsNotCountedAsFailure() throws IOException {
        IndexShard shard = newStartedShard(true);
        closeShards(shard);

        assertThat(flushFailure(shard), instanceOf(IndexShardClosedException.class));

        assertFlushFailureCount(0L);
    }

    /**
     * The failure is thrown from {@code ensureCanFlush()} so that it surfaces inside the engine's flush, where failures are counted.
     * A pending translog recovery is expected and must not count. An {@link AlreadyClosedException} must not count either, because the
     * index writer or translog was closed by something other than this flush.
     */
    public void testFlushFailureClassification() throws IOException {
        AtomicReference<RuntimeException> engineFailure = new AtomicReference<>();
        IndexShard shard = newStartedShard(true, Settings.EMPTY, config -> new InternalEngine(config) {
            @Override
            protected void ensureCanFlush() {
                super.ensureCanFlush();
                if (engineFailure.get() != null) {
                    throw engineFailure.get();
                }
            }
        });

        engineFailure.set(new PendingTranslogRecoveryException("pending translog recovery"));
        flushFailure(shard);
        assertFlushFailureCount(0L);

        engineFailure.set(new AlreadyClosedException("index writer closed by another thread"));
        flushFailure(shard);
        assertFlushFailureCount(0L);

        engineFailure.set(new IllegalStateException("unexpected"));
        flushFailure(shard);
        assertFlushFailureCount(1L);
        final Measurement lastFailure = flushFailureMeasurements().getLast();
        assertThat(lastFailure.attributes().get(MetricAttributes.ERROR_TYPE), equalTo("IllegalStateException"));
        assertThat(lastFailure.attributes().get(MetricAttributes.ES_INDEX_MODE), equalTo(IndexMode.STANDARD.getName()));

        engineFailure.set(null);
        flushShard(shard);
        assertFlushFailureCount(1L);
        closeShards(shard);
    }

    /**
     * The final flush when a shard closes, as on relocation or shutdown, completes a no-op listener, so the metric is the only signal
     * that it failed.
     */
    public void testFinalFlushFailureOnCloseIsCounted() throws IOException {
        AtomicReference<RuntimeException> engineFailure = new AtomicReference<>();
        IndexShard shard = newStartedShard(true, Settings.EMPTY, config -> new InternalEngine(config) {
            @Override
            protected void ensureCanFlush() {
                super.ensureCanFlush();
                RuntimeException e = engineFailure.getAndSet(null);
                if (e != null) {
                    throw e;
                }
            }
        });
        indexDoc(shard, "_doc", "1");
        engineFailure.set(new IllegalStateException("unexpected"));

        IOUtils.close(() -> flushAndCloseShardNoCheck(shard), shard.store());

        assertThat("the final flush must reach the engine", engineFailure.get(), nullValue());
        assertFlushFailureCount(1L);
    }

    private Exception flushFailure(IndexShard shard) {
        AtomicReference<Exception> failure = new AtomicReference<>();
        shard.flush(
            new FlushRequest().force(true).waitIfOngoing(true),
            ActionListener.wrap(result -> fail("flush must fail"), failure::set)
        );
        assertThat(failure.get(), notNullValue());
        return failure.get();
    }

    private List<Measurement> flushFailureMeasurements() {
        return flushMeterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, FlushMetrics.FLUSH_UNEXPECTED_FAILURE_TOTAL);
    }

    private void assertFlushFailureCount(long failed) {
        assertThat(flushFailureMeasurements().stream().mapToLong(m -> m.getLong()).sum(), equalTo(failed));
    }

    public void testIndexingErrors() throws IOException {
        AtomicBoolean throwOnIndex = new AtomicBoolean();
        IndexShard shard = newStartedShard(randomBoolean(), Settings.EMPTY, config -> new InternalEngine(config) {
            @Override
            public IndexResult index(Index index) throws IOException {
                if (throwOnIndex.get()) {
                    throw new IOException("test indexing errors");
                } else {
                    return super.index(index);
                }
            }
        });
        long nbIndexedDocs = randomIntBetween(1, 10);
        AtomicLong nbFailed = new AtomicLong();
        for (int id = 0; id < nbIndexedDocs; id++) {
            throwOnIndex.set(randomBoolean());
            if (throwOnIndex.get()) {
                nbFailed.incrementAndGet();
                int finalId = id;
                expectThrows(IOException.class, () -> indexDoc(shard, "_doc", "test" + finalId));
            } else {
                Engine.IndexResult indexResult = indexDoc(shard, "_doc", "test" + id);
                assertThat(indexResult.isCreated(), is(true));
            }
        }
        assertThat(shard.indexingStats().getTotal().getIndexFailedCount(), equalTo(nbFailed.get()));
        assertThat(shard.indexingStats().getTotal().getIndexFailedDueToVersionConflictCount(), equalTo(0L));
        assertThat(shard.indexingStats().getTotal().getIndexCount(), equalTo(nbIndexedDocs - nbFailed.get()));
        closeShards(shard);
    }

    public void testIndexingErrorsDueToVersionConflict() throws IOException {
        AtomicBoolean throwOnIndex = new AtomicBoolean();
        IndexShard shard = newStartedShard(true, Settings.EMPTY, config -> new InternalEngine(config) {
            @Override
            public IndexResult index(Index index) throws IOException {
                if (throwOnIndex.get()) {
                    throw new IOException("test indexing errors");
                } else {
                    return super.index(index);
                }
            }
        });
        long nbIndexedDocs = randomIntBetween(1, 10);
        AtomicLong indexingFailedCount = new AtomicLong();
        AtomicLong indexingFailedWithVersionConflictCount = new AtomicLong();
        AtomicLong indexingSuccessCount = new AtomicLong();
        for (int id = 0; id < nbIndexedDocs; id++) {
            if (randomBoolean()) {
                // version conflict
                throwOnIndex.set(false);
                indexingFailedWithVersionConflictCount.incrementAndGet();
                indexingFailedCount.incrementAndGet();
                Engine.IndexResult indexResult = indexDoc(shard, "test" + id, 10L, "{}", XContentType.JSON, null);
                assertThat(indexResult.isCreated(), is(false));
                assertThat(indexResult.getFailure(), instanceOf(VersionConflictEngineException.class));
            } else {
                throwOnIndex.set(randomBoolean());
                int finalId = id;
                if (throwOnIndex.get()) {
                    // indexing failure
                    indexingFailedCount.incrementAndGet();
                    expectThrows(IOException.class, () -> indexDoc(shard, "_doc", "test" + finalId));
                } else {
                    // indexing successful
                    indexingSuccessCount.incrementAndGet();
                    Engine.IndexResult indexResult = indexDoc(shard, "_doc", "test" + id);
                    assertThat(indexResult.isCreated(), is(true));
                }
            }
        }
        assertThat(shard.indexingStats().getTotal().getIndexCount(), equalTo(indexingSuccessCount.get()));
        assertThat(shard.indexingStats().getTotal().getIndexFailedCount(), equalTo(indexingFailedCount.get()));
        assertThat(
            shard.indexingStats().getTotal().getIndexFailedDueToVersionConflictCount(),
            equalTo(indexingFailedWithVersionConflictCount.get())
        );
        closeShards(shard);
    }

    public void testIndexingErrorsDueToTooManyDocs() throws IOException {
        final int maxDocs = randomIntBetween(5, 20);
        IndexShard shard = newStartedShard(true, Settings.EMPTY, config -> EngineTestCase.createEngine(config, maxDocs));
        for (int id = 0; id < maxDocs; id++) {
            assertThat(indexDoc(shard, "_doc", "accepted" + id).isCreated(), is(true));
        }
        final int rejectedCount = randomIntBetween(1, 10);
        for (int id = 0; id < rejectedCount; id++) {
            Engine.IndexResult indexResult = indexDoc(shard, "_doc", "rejected" + id);
            assertThat(indexResult.getFailure(), instanceOf(IllegalArgumentException.class));
            assertThat(InternalEngine.isTooManyDocsFailure(indexResult.getFailure()), is(true));
        }
        IndexingStats.Stats stats = shard.indexingStats().getTotal();
        assertThat(stats.getIndexCount(), equalTo((long) maxDocs));
        assertThat(stats.getIndexFailedCount(), equalTo((long) rejectedCount));
        assertThat(stats.getIndexFailedDueToTooManyDocsCount(), equalTo((long) rejectedCount));
        assertThat(stats.getIndexFailedDueToVersionConflictCount(), equalTo(0L));
        closeShards(shard);
    }

    public void testRefreshMetric() throws IOException {
        IndexShard shard = newStartedShard();
        // refresh on: finalize and end of recovery
        // finalizing a replica involves two refreshes with soft deletes because of estimateNumberOfHistoryOperations()
        final long initialRefreshes = shard.routingEntry().primary() || shard.indexSettings().isSoftDeleteEnabled() == false ? 2L : 3L;
        assertThat(shard.refreshStats().getTotal(), equalTo(initialRefreshes));
        long initialTotalTime = shard.refreshStats().getTotalTimeInMillis();
        // check time advances
        for (int i = 1; shard.refreshStats().getTotalTimeInMillis() == initialTotalTime; i++) {
            indexDoc(shard, "_doc", "test");
            assertThat(shard.refreshStats().getTotal(), equalTo(initialRefreshes + i - 1));
            shard.refresh("test");
            assertThat(shard.refreshStats().getTotal(), equalTo(initialRefreshes + i));
            assertThat(shard.refreshStats().getTotalTimeInMillis(), greaterThanOrEqualTo(initialTotalTime));
        }
        long refreshCount = shard.refreshStats().getTotal();
        indexDoc(shard, "_doc", "test");
        try (Engine.GetResult ignored = shard.get(new Engine.Get(true, false, "test"), SplitShardCountSummary.IRRELEVANT)) {
            assertThat(shard.refreshStats().getTotal(), equalTo(refreshCount + 1));
        }
        indexDoc(shard, "_doc", "test");
        shard.writeIndexingBuffer();
        // This did not actually run a refresh, it called IndexWriter#flushNextBuffer()
        assertThat(shard.refreshStats().getTotal(), equalTo(refreshCount + 1));
        shard.refresh("force");
        assertThat(shard.refreshStats().getTotal(), equalTo(refreshCount + 2));
        closeShards(shard);
    }

    public void testExternalRefreshMetric() throws IOException {
        IndexShard shard = newStartedShard();
        assertThat(shard.refreshStats().getExternalTotal(), equalTo(2L)); // refresh on: finalize and end of recovery
        long initialTotalTime = shard.refreshStats().getExternalTotalTimeInMillis();
        // check time advances
        for (int i = 1; shard.refreshStats().getExternalTotalTimeInMillis() == initialTotalTime; i++) {
            indexDoc(shard, "_doc", "test");
            assertThat(shard.refreshStats().getExternalTotal(), equalTo(2L + i - 1));
            shard.refresh("test");
            assertThat(shard.refreshStats().getExternalTotal(), equalTo(2L + i));
            assertThat(shard.refreshStats().getExternalTotalTimeInMillis(), greaterThanOrEqualTo(initialTotalTime));
        }
        final long externalRefreshCount = shard.refreshStats().getExternalTotal();
        final long extraInternalRefreshes = shard.routingEntry().primary() || shard.indexSettings().isSoftDeleteEnabled() == false ? 0 : 1;
        indexDoc(shard, "_doc", "test");
        try (Engine.GetResult ignored = shard.get(new Engine.Get(true, false, "test"), SplitShardCountSummary.IRRELEVANT)) {
            assertThat(shard.refreshStats().getExternalTotal(), equalTo(externalRefreshCount));
            assertThat(shard.refreshStats().getExternalTotal(), equalTo(shard.refreshStats().getTotal() - 1 - extraInternalRefreshes));
        }
        indexDoc(shard, "_doc", "test");
        // This runs IndexWriter#flushNextBuffer internally
        shard.writeIndexingBuffer();
        assertThat(shard.refreshStats().getExternalTotal(), equalTo(externalRefreshCount));
        assertThat(shard.refreshStats().getExternalTotal(), equalTo(shard.refreshStats().getTotal() - 1 - extraInternalRefreshes));
        closeShards(shard);
    }

    public void testShardFieldStats() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build();
        IndexShard shard = newShard(true, settings);
        assertNull(shard.getShardFieldStats());
        recoverShardFromStore(shard);
        ShardFieldStats stats = shard.getShardFieldStats();
        assertNotNull(stats);
        assertThat(stats.numSegments(), equalTo(0));
        assertThat(stats.totalFields(), equalTo(0));
        assertThat(stats.fieldUsages(), equalTo(0L));
        assertThat(stats.postingsInMemoryBytes(), equalTo(0L));

        boolean postingsBytesTrackingEnabled = DiscoveryNode.isStateless(shard.indexSettings().getNodeSettings());

        // index some documents
        int numDocs = between(2, 10);
        for (int i = 0; i < numDocs; i++) {
            indexDoc(shard, "_doc", "first_" + i, """
                {
                    "f1": "foo",
                    "f2": "bar"
                }
                """);
        }
        assertThat(shard.getShardFieldStats(), sameInstance(stats));
        shard.refresh("test");
        stats = shard.getShardFieldStats();
        assertThat(stats.numSegments(), equalTo(1));
        // _id, _source, _version, _primary_term, _seq_no, f1, f1.keyword, f2, f2.keyword,
        assertThat(stats.totalFields(), equalTo(9));
        // _id(term), _source(0), _version(dv), _primary_term(dv), _seq_no(point,dv), f1(postings,norms),
        // f1.keyword(term,dv), f2(postings,norms), f2.keyword(term,dv),
        assertThat(stats.fieldUsages(), equalTo(13L));
        // _id: (5,8), f1: 3, f1.keyword: 3, f2: 3, f2.keyword: 3
        // 5 + 8 + 3 + 3 + 3 + 3 = 25
        assertThat(stats.postingsInMemoryBytes(), equalTo(postingsBytesTrackingEnabled ? 25L : 0L));
        // don't re-compute on refresh without change
        if (randomBoolean()) {
            shard.refresh("test");
        } else {
            // trigger internal refresh
            shard.newChangesSnapshot(
                "test",
                0,
                Long.MAX_VALUE,
                false,
                randomBoolean(),
                randomBoolean(),
                randomLongBetween(1, ByteSizeValue.ofMb(32).getBytes()),
                RecoverySettings.DEFAULT_MAX_PRELOADED_SOURCE_SIZE.getBytes()
            ).close();
        }
        assertThat(shard.getShardFieldStats(), sameInstance(stats));
        // index more docs
        numDocs = between(1, 10);
        indexDoc(shard, "_doc", "first_0", """
            {
                "f1": "lorem",
                "f2": "bar",
                "f3": "sit amet"
            }
            """);
        for (int i = 0; i < numDocs; i++) {
            indexDoc(shard, "_doc", "first_" + i + 1, """
                {
                    "f1": "foo",
                    "f2": "ipsum",
                    "f3": "foobar"
                }
                """);
        }
        if (randomBoolean()) {
            shard.refresh("test");
        } else {
            // trigger internal refresh
            shard.newChangesSnapshot(
                "test",
                0,
                Long.MAX_VALUE,
                false,
                randomBoolean(),
                randomBoolean(),
                randomLongBetween(1, ByteSizeValue.ofMb(32).getBytes()),
                RecoverySettings.DEFAULT_MAX_PRELOADED_SOURCE_SIZE.getBytes()
            ).close();
        }
        stats = shard.getShardFieldStats();
        assertThat(stats.numSegments(), equalTo(2));
        // 9 + _id, _source, _version, _primary_term, _seq_no, f1, f1.keyword, f2, f2.keyword, f3, f3.keyword
        assertThat(stats.totalFields(), equalTo(21));
        // first segment: 13, second segment: 13 + f3(postings,norms) + f3.keyword(term,dv), and __soft_deletes to previous segment
        assertThat(stats.fieldUsages(), equalTo(31L));
        // segment 1: 25 (see above)
        // segment 2: _id: (5,6), f1: (3,5), f1.keyword: (3,5), f2: (3,5), f2.keyword: (3,5), f3: (4,3), f3.keyword: (6,8)
        // (5+6) + (3+5) + (3+5) + (3+5) + (3+5) + (4+3) + (6+8) = 64
        // 25 + 64 = 89
        assertThat(stats.postingsInMemoryBytes(), equalTo(postingsBytesTrackingEnabled ? 89L : 0L));
        shard.forceMerge(new ForceMergeRequest().maxNumSegments(1).flush(true));
        stats = shard.getShardFieldStats();
        assertThat(stats.numSegments(), equalTo(1));
        assertThat(stats.totalFields(), equalTo(12));
        // _id(term), _source(0), _version(dv), _primary_term(dv), _seq_no(point,dv), f1(postings,norms),
        // f1.keyword(term,dv), f2(postings,norms), f2.keyword(term,dv), f3(postings,norms), f3.keyword(term,dv), __soft_deletes
        assertThat(stats.fieldUsages(), equalTo(18L));
        // _id: (5,8), f1: (3,5), f1.keyword: (3,5), f2: (3,5), f2.keyword: (3,5), f3: (4,3), f3.keyword: (6,8)
        assertThat(stats.postingsInMemoryBytes(), equalTo(postingsBytesTrackingEnabled ? 66L : 0L));
        closeShards(shard);
    }

    public void testIndexingOperationsListeners() throws IOException {
        IndexShard shard = newStartedShard(true);
        indexDoc(shard, "_doc", "0", "{\"foo\" : \"bar\"}");
        shard.updateLocalCheckpointForShard(shard.shardRouting.allocationId().getId(), 0);
        AtomicInteger preIndex = new AtomicInteger();
        AtomicInteger postIndexCreate = new AtomicInteger();
        AtomicInteger postIndexUpdate = new AtomicInteger();
        AtomicInteger postIndexException = new AtomicInteger();
        AtomicInteger preDelete = new AtomicInteger();
        AtomicInteger postDelete = new AtomicInteger();
        AtomicInteger postDeleteException = new AtomicInteger();
        flushAndCloseShardNoCheck(shard);
        shard = reinitShard(shard, new IndexingOperationListener() {
            @Override
            public Engine.Index preIndex(ShardId shardId, Engine.Index operation) {
                preIndex.incrementAndGet();
                return operation;
            }

            @Override
            public void postIndex(ShardId shardId, Engine.Index index, Engine.IndexResult result) {
                switch (result.getResultType()) {
                    case SUCCESS:
                        if (result.isCreated()) {
                            postIndexCreate.incrementAndGet();
                        } else {
                            postIndexUpdate.incrementAndGet();
                        }
                        break;
                    case FAILURE:
                        postIndex(shardId, index, result.getFailure());
                        break;
                    default:
                        fail("unexpected result type:" + result.getResultType());
                }
            }

            @Override
            public void postIndex(ShardId shardId, Engine.Index index, Exception ex) {
                postIndexException.incrementAndGet();
            }

            @Override
            public Engine.Delete preDelete(ShardId shardId, Engine.Delete delete) {
                preDelete.incrementAndGet();
                return delete;
            }

            @Override
            public void postDelete(ShardId shardId, Engine.Delete delete, Engine.DeleteResult result) {
                switch (result.getResultType()) {
                    case SUCCESS -> postDelete.incrementAndGet();
                    case FAILURE -> postDelete(shardId, delete, result.getFailure());
                    default -> fail("unexpected result type:" + result.getResultType());
                }
            }

            @Override
            public void postDelete(ShardId shardId, Engine.Delete delete, Exception ex) {
                postDeleteException.incrementAndGet();

            }
        });
        recoverShardFromStore(shard);

        indexDoc(shard, "_doc", "1");
        assertEquals(1, preIndex.get());
        assertEquals(1, postIndexCreate.get());
        assertEquals(0, postIndexUpdate.get());
        assertEquals(0, postIndexException.get());
        assertEquals(0, preDelete.get());
        assertEquals(0, postDelete.get());
        assertEquals(0, postDeleteException.get());

        indexDoc(shard, "_doc", "1");
        assertEquals(2, preIndex.get());
        assertEquals(1, postIndexCreate.get());
        assertEquals(1, postIndexUpdate.get());
        assertEquals(0, postIndexException.get());
        assertEquals(0, preDelete.get());
        assertEquals(0, postDelete.get());
        assertEquals(0, postDeleteException.get());

        deleteDoc(shard, "1");

        assertEquals(2, preIndex.get());
        assertEquals(1, postIndexCreate.get());
        assertEquals(1, postIndexUpdate.get());
        assertEquals(0, postIndexException.get());
        assertEquals(1, preDelete.get());
        assertEquals(1, postDelete.get());
        assertEquals(0, postDeleteException.get());

        closeShardNoCheck(shard);
        shard.state = IndexShardState.STARTED; // It will generate exception

        try {
            indexDoc(shard, "_doc", "1");
            fail();
        } catch (AlreadyClosedException e) {

        }

        assertEquals(2, preIndex.get());
        assertEquals(1, postIndexCreate.get());
        assertEquals(1, postIndexUpdate.get());
        assertEquals(0, postIndexException.get());
        assertEquals(1, preDelete.get());
        assertEquals(1, postDelete.get());
        assertEquals(0, postDeleteException.get());
        try {
            deleteDoc(shard, "1");
            fail();
        } catch (AlreadyClosedException e) {

        }

        assertEquals(2, preIndex.get());
        assertEquals(1, postIndexCreate.get());
        assertEquals(1, postIndexUpdate.get());
        assertEquals(0, postIndexException.get());
        assertEquals(1, preDelete.get());
        assertEquals(1, postDelete.get());
        assertEquals(0, postDeleteException.get());

        closeShards(shard);
    }

    public void testLockingBeforeAndAfterRelocated() throws Exception {
        final IndexShard shard = newStartedShard(true);
        final ShardRouting routing = ShardRoutingHelper.relocate(shard.routingEntry(), "other_node", RecoveryPriority.RELOCATE_REBALANCING);
        IndexShardTestCase.updateRoutingEntry(shard, routing);
        CountDownLatch latch = new CountDownLatch(1);
        Thread recoveryThread = new Thread(() -> {
            latch.countDown();
            blockingCallRelocated(shard, routing, (primaryContext, listener) -> listener.onResponse(null));
        });

        try (Releasable ignored = acquirePrimaryOperationPermitBlockingly(shard)) {
            // start finalization of recovery
            recoveryThread.start();
            latch.await();
            // recovery can only be finalized after we release the current primaryOperationLock
            assertFalse(shard.isRelocatedPrimary());
        }
        // recovery can be now finalized
        recoveryThread.join();
        assertTrue(shard.isRelocatedPrimary());
        final ExecutionException e = expectThrows(ExecutionException.class, () -> acquirePrimaryOperationPermitBlockingly(shard));
        assertThat(e.getCause(), instanceOf(ShardNotInPrimaryModeException.class));
        assertThat(e.getCause(), hasToString(containsString("shard is not in primary mode")));

        closeShards(shard);
    }

    public void testDelayedOperationsBeforeAndAfterRelocated() throws Exception {
        final IndexShard shard = newStartedShard(true);
        final ShardRouting routing = ShardRoutingHelper.relocate(shard.routingEntry(), "other_node", RecoveryPriority.RELOCATE_REBALANCING);
        IndexShardTestCase.updateRoutingEntry(shard, routing);
        final CountDownLatch startRecovery = new CountDownLatch(1);
        final CountDownLatch relocationStarted = new CountDownLatch(1);
        Thread recoveryThread = new Thread(() -> {
            try {
                startRecovery.await();
                shard.relocated(
                    routing.relocatingNodeId(),
                    routing.getTargetRelocatingShard().allocationId().getId(),
                    (primaryContext, listener) -> {
                        relocationStarted.countDown();
                        listener.onResponse(null);
                    },
                    ActionListener.noop()
                );
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });

        recoveryThread.start();

        final int numberOfAcquisitions = randomIntBetween(1, 10);
        final List<Runnable> assertions = new ArrayList<>(numberOfAcquisitions);
        final int recoveryIndex = randomIntBetween(0, numberOfAcquisitions - 1);

        for (int i = 0; i < numberOfAcquisitions; i++) {
            final PlainActionFuture<Releasable> onLockAcquired;
            if (i < recoveryIndex) {
                final AtomicBoolean invoked = new AtomicBoolean();
                onLockAcquired = new PlainActionFuture<>() {

                    @Override
                    public void onResponse(Releasable releasable) {
                        invoked.set(true);
                        releasable.close();
                        super.onResponse(releasable);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        throw new AssertionError();
                    }

                };
                assertions.add(() -> assertTrue(invoked.get()));
            } else if (recoveryIndex == i) {
                startRecovery.countDown();
                relocationStarted.await();
                onLockAcquired = new PlainActionFuture<>();
                assertions.add(() -> {
                    final ExecutionException e = expectThrows(ExecutionException.class, () -> onLockAcquired.get(30, TimeUnit.SECONDS));
                    assertThat(e.getCause(), instanceOf(ShardNotInPrimaryModeException.class));
                    assertThat(e.getCause(), hasToString(containsString("shard is not in primary mode")));
                });
            } else {
                onLockAcquired = new PlainActionFuture<>();
                assertions.add(() -> {
                    final ExecutionException e = expectThrows(ExecutionException.class, () -> onLockAcquired.get(30, TimeUnit.SECONDS));
                    assertThat(e.getCause(), instanceOf(ShardNotInPrimaryModeException.class));
                    assertThat(e.getCause(), hasToString(containsString("shard is not in primary mode")));
                });
            }

            shard.acquirePrimaryOperationPermit(onLockAcquired, writeExecutor);
        }

        for (final Runnable assertion : assertions) {
            assertion.run();
        }

        recoveryThread.join();

        closeShards(shard);
    }

    public void testStressRelocated() throws Exception {
        final IndexShard shard = newStartedShard(true);
        assertFalse(shard.isRelocatedPrimary());
        final ShardRouting routing = ShardRoutingHelper.relocate(shard.routingEntry(), "other_node", RecoveryPriority.RELOCATE_REBALANCING);
        IndexShardTestCase.updateRoutingEntry(shard, routing);
        final int numThreads = randomIntBetween(2, 4);
        Thread[] indexThreads = new Thread[numThreads];
        CountDownLatch allPrimaryOperationLocksAcquired = new CountDownLatch(numThreads);
        CyclicBarrier barrier = new CyclicBarrier(numThreads + 1);
        for (int i = 0; i < indexThreads.length; i++) {
            indexThreads[i] = new Thread() {
                @Override
                public void run() {
                    try (Releasable operationLock = acquirePrimaryOperationPermitBlockingly(shard)) {
                        allPrimaryOperationLocksAcquired.countDown();
                        barrier.await();
                    } catch (InterruptedException | BrokenBarrierException | ExecutionException e) {
                        throw new RuntimeException(e);
                    }
                }
            };
            indexThreads[i].start();
        }
        AtomicBoolean relocated = new AtomicBoolean();
        final Thread recoveryThread = new Thread(() -> {
            blockingCallRelocated(shard, routing, (primaryContext, listener) -> listener.onResponse(null));
            relocated.set(true);
        });
        // ensure we wait for all primary operation locks to be acquired
        allPrimaryOperationLocksAcquired.await();
        // start recovery thread
        recoveryThread.start();
        assertThat(relocated.get(), equalTo(false));
        assertThat(shard.getActiveOperationsCount(), greaterThan(0));
        // ensure we only transition after pending operations completed
        assertFalse(shard.isRelocatedPrimary());
        // complete pending operations
        barrier.await();
        // complete recovery/relocation
        recoveryThread.join();
        // ensure relocated successfully once pending operations are done
        assertThat(relocated.get(), equalTo(true));
        assertTrue(shard.isRelocatedPrimary());
        assertThat(shard.getActiveOperationsCount(), equalTo(0));

        for (Thread indexThread : indexThreads) {
            indexThread.join();
        }

        closeShards(shard);
    }

    public void testRelocatedShardCanNotBeRevived() throws IOException {
        final IndexShard shard = newStartedShard(true);
        final ShardRouting originalRouting = shard.routingEntry();
        final ShardRouting routing = ShardRoutingHelper.relocate(originalRouting, "other_node", RecoveryPriority.RELOCATE_REBALANCING);
        IndexShardTestCase.updateRoutingEntry(shard, routing);
        blockingCallRelocated(shard, routing, (primaryContext, listener) -> listener.onResponse(null));
        expectThrows(IllegalIndexShardStateException.class, () -> IndexShardTestCase.updateRoutingEntry(shard, originalRouting));
        closeShards(shard);
    }

    public void testRecoveringShardFailsIfStartedTooSoon() throws IOException {
        final IndexShard shard = newShard(false);
        final ShardRouting originalRouting = shard.routingEntry();
        final ShardRouting startedRouting = ShardRoutingHelper.moveToStarted(originalRouting);
        assertThat(
            expectThrows(IllegalIndexShardStateException.class, () -> IndexShardTestCase.updateRoutingEntry(shard, startedRouting))
                .getMessage(),
            containsString("stale shard-started event")
        );
        closeShards(shard);
    }

    public void testShardCanNotBeMarkedAsRelocatedIfRelocationCancelled() throws IOException {
        final IndexShard shard = newStartedShard(true);
        final ShardRouting originalRouting = shard.routingEntry();
        final ShardRouting relocationRouting = ShardRoutingHelper.relocate(
            originalRouting,
            "other_node",
            RecoveryPriority.RELOCATE_REBALANCING
        );
        IndexShardTestCase.updateRoutingEntry(shard, relocationRouting);
        IndexShardTestCase.updateRoutingEntry(shard, originalRouting);
        safeAwaitFailure(
            IllegalIndexShardStateException.class,
            Void.class,
            listener -> shard.relocated(
                relocationRouting.relocatingNodeId(),
                relocationRouting.getTargetRelocatingShard().allocationId().getId(),
                (primaryContext, l) -> fail("should not be called"),
                listener
            )
        );
        closeShards(shard);
    }

    public void testRelocatedShardCanNotBeRevivedConcurrently() throws IOException, InterruptedException, BrokenBarrierException {
        final IndexShard shard = newStartedShard(true);
        final ShardRouting originalRouting = shard.routingEntry();
        final ShardRouting relocationRouting = ShardRoutingHelper.relocate(
            originalRouting,
            "other_node",
            RecoveryPriority.RELOCATE_REBALANCING
        );
        IndexShardTestCase.updateRoutingEntry(shard, relocationRouting);
        CyclicBarrier cyclicBarrier = new CyclicBarrier(3);
        AtomicReference<Exception> relocationException = new AtomicReference<>();
        Thread relocationThread = new Thread(new AbstractRunnable() {
            @Override
            public void onFailure(Exception e) {
                relocationException.set(e);
            }

            @Override
            protected void doRun() throws Exception {
                cyclicBarrier.await();
                final var relocatedCompleteLatch = new CountDownLatch(1);
                shard.relocated(
                    relocationRouting.relocatingNodeId(),
                    relocationRouting.getTargetRelocatingShard().allocationId().getId(),
                    (primaryContext, listener) -> listener.onResponse(null),
                    ActionListener.releaseAfter(ActionListener.wrap(r -> {}, relocationException::set), relocatedCompleteLatch::countDown)
                );
                safeAwait(relocatedCompleteLatch);
            }
        });
        relocationThread.start();
        AtomicReference<Exception> cancellingException = new AtomicReference<>();
        Thread cancellingThread = new Thread(new AbstractRunnable() {
            @Override
            public void onFailure(Exception e) {
                cancellingException.set(e);
            }

            @Override
            protected void doRun() throws Exception {
                cyclicBarrier.await();
                IndexShardTestCase.updateRoutingEntry(shard, originalRouting);
            }
        });
        cancellingThread.start();
        cyclicBarrier.await();
        relocationThread.join();
        cancellingThread.join();
        if (shard.isRelocatedPrimary()) {
            logger.debug("shard was relocated successfully");
            assertThat(cancellingException.get(), instanceOf(IllegalIndexShardStateException.class));
            assertThat("current routing:" + shard.routingEntry(), shard.routingEntry().relocating(), equalTo(true));
            assertThat(relocationException.get(), nullValue());
        } else {
            logger.debug("shard relocation was cancelled");
            assertThat(
                relocationException.get(),
                either(instanceOf(IllegalIndexShardStateException.class)).or(instanceOf(IllegalStateException.class))
            );
            assertThat("current routing:" + shard.routingEntry(), shard.routingEntry().relocating(), equalTo(false));
            assertThat(cancellingException.get(), nullValue());

        }
        closeShards(shard);
    }

    public void testRelocateMismatchedTarget() throws Exception {
        final IndexShard shard = newStartedShard(true);
        final ShardRouting original = shard.routingEntry();

        final ShardRouting wrongTargetNodeShardRouting = ShardRoutingHelper.relocate(
            original,
            "node_1",
            RecoveryPriority.RELOCATE_REBALANCING
        );
        IndexShardTestCase.updateRoutingEntry(shard, wrongTargetNodeShardRouting);
        IndexShardTestCase.updateRoutingEntry(shard, original);

        final ShardRouting wrongTargetAllocationIdShardRouting = ShardRoutingHelper.relocate(
            original,
            "node_2",
            RecoveryPriority.RELOCATE_REBALANCING
        );
        IndexShardTestCase.updateRoutingEntry(shard, wrongTargetAllocationIdShardRouting);
        IndexShardTestCase.updateRoutingEntry(shard, original);

        final ShardRouting correctShardRouting = ShardRoutingHelper.relocate(original, "node_2", RecoveryPriority.RELOCATE_REBALANCING);
        IndexShardTestCase.updateRoutingEntry(shard, correctShardRouting);

        final AtomicBoolean relocated = new AtomicBoolean();

        final IllegalIndexShardStateException wrongNodeException = safeAwaitFailure(
            IllegalIndexShardStateException.class,
            Void.class,
            listener -> shard.relocated(
                wrongTargetNodeShardRouting.relocatingNodeId(),
                wrongTargetNodeShardRouting.getTargetRelocatingShard().allocationId().getId(),
                (ctx, l) -> relocated.set(true),
                listener
            )
        );
        assertThat(
            wrongNodeException.getMessage(),
            equalTo("CurrentState[STARTED] : shard is no longer relocating to node [node_1]: " + correctShardRouting)
        );
        assertFalse(relocated.get());

        final IllegalStateException wrongTargetIdException = safeAwaitFailure(
            IllegalStateException.class,
            Void.class,
            listener -> shard.relocated(
                wrongTargetAllocationIdShardRouting.relocatingNodeId(),
                wrongTargetAllocationIdShardRouting.getTargetRelocatingShard().allocationId().getId(),
                (ctx, l) -> relocated.set(true),
                listener
            )
        );
        assertThat(
            wrongTargetIdException.getMessage(),
            equalTo(
                "relocation target ["
                    + wrongTargetAllocationIdShardRouting.getTargetRelocatingShard().allocationId().getId()
                    + "] is no longer part of the replication group"
            )
        );
        assertFalse(relocated.get());

        blockingCallRelocated(shard, correctShardRouting, (ctx, listener) -> {
            relocated.set(true);
            listener.onResponse(null);
        });
        assertTrue(relocated.get());
        closeShards(shard);
    }

    public void testActivelyRelocatingPrimaryIgnoresStaleAttempts() throws IOException {
        final IndexShard indexShard = newStartedShard(true);
        try {
            assertFalse(indexShard.isActivelyRelocatingPrimary());
            final long staleVersion = randomLongBetween(1, 100);
            final long newerVersion = staleVersion + randomLongBetween(1, 100);

            // The stale attempt starts first, the newer one takes over and the stale completion is a no-op.
            final var staleAttempt = indexShard.markActivelyRelocatingPrimary(staleVersion);
            assertTrue(indexShard.isActivelyRelocatingPrimary());
            final var newerAttempt = indexShard.markActivelyRelocatingPrimary(newerVersion);
            staleAttempt.close();
            assertTrue(indexShard.isActivelyRelocatingPrimary());
            newerAttempt.close();
            assertFalse(indexShard.isActivelyRelocatingPrimary());

            // A stale attempt that only starts after a newer one completed is ignored.
            final var lateStaleAttempt = indexShard.markActivelyRelocatingPrimary(staleVersion);
            assertFalse(indexShard.isActivelyRelocatingPrimary());
            lateStaleAttempt.close();
            assertFalse(indexShard.isActivelyRelocatingPrimary());

            // A newer attempt that completes before a stale one clears the marker, even though the stale one is still unwinding.
            final long latestVersion = newerVersion + randomLongBetween(1, 100);
            final var latestAttempt = indexShard.markActivelyRelocatingPrimary(latestVersion);
            final var staleAfterLatest = indexShard.markActivelyRelocatingPrimary(newerVersion);
            assertTrue(indexShard.isActivelyRelocatingPrimary());
            latestAttempt.close();
            assertFalse(indexShard.isActivelyRelocatingPrimary());
            staleAfterLatest.close();
            assertFalse(indexShard.isActivelyRelocatingPrimary());
        } finally {
            closeShards(indexShard);
        }
    }

    public void testRecoverFromStoreWithOutOfOrderDelete() throws IOException {
        /*
         * The flow of this test:
         * - delete #1
         * - roll generation (to create gen 2)
         * - index #0
         * - index #3
         * - flush (commit point has max_seqno 3, and local checkpoint 1 -> points at gen 2, previous commit point is maintained)
         * - index #2
         * - index #5
         * - If flush and then recover from the existing store, delete #1 will be removed while index #0 is still retained and replayed.
         */
        final IndexShard shard = newStartedShard(false);
        long primaryTerm = shard.getOperationPrimaryTerm();
        shard.advanceMaxSeqNoOfUpdatesOrDeletes(1); // manually advance msu for this delete
        shard.applyDeleteOperationOnReplica(1, primaryTerm, 2, "id", null);
        shard.getEngine().rollTranslogGeneration(); // isolate the delete in it's own generation
        shard.applyIndexOperationOnReplica(
            0,
            primaryTerm,
            1,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
            false,
            new SourceToParse("id", new BytesArray("{}"), XContentType.JSON)
        );
        shard.applyIndexOperationOnReplica(
            3,
            primaryTerm,
            3,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
            false,
            new SourceToParse("id-3", new BytesArray("{}"), XContentType.JSON)
        );
        // Flushing a new commit with local checkpoint=1 allows to skip the translog gen #1 in recovery.
        shard.flush(new FlushRequest().force(true).waitIfOngoing(true));
        shard.applyIndexOperationOnReplica(
            2,
            primaryTerm,
            3,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
            false,
            new SourceToParse("id-2", new BytesArray("{}"), XContentType.JSON)
        );
        shard.applyIndexOperationOnReplica(
            5,
            primaryTerm,
            1,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
            false,
            new SourceToParse("id-5", new BytesArray("{}"), XContentType.JSON)
        );
        shard.sync(); // advance local checkpoint

        final int translogOps;
        final int replayedOps;
        if (randomBoolean()) {
            // Advance the global checkpoint to remove the 1st commit; this shard will recover the 2nd commit.
            shard.updateGlobalCheckpointOnReplica(3, "test");
            logger.info("--> flushing shard");
            shard.flush(new FlushRequest().force(true).waitIfOngoing(true));
            translogOps = 4; // delete #1 won't be replayed.
            replayedOps = 3;
        } else {
            if (randomBoolean()) {
                shard.getEngine().rollTranslogGeneration();
            }
            translogOps = 5;
            replayedOps = 5;
        }

        final ShardRouting replicaRouting = shard.routingEntry();
        final ShardRouting reinitRouting = shardRoutingBuilder(
            replicaRouting.shardId(),
            replicaRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        ).withRecoverySource(RecoverySource.ExistingStoreRecoverySource.INSTANCE).build();
        IndexShard newShard = reinitShard(shard, reinitRouting, null);
        newShard.markAsRecovering("store");
        recoverFromStore(newShard);
        assertEquals(replayedOps, newShard.recoveryState().getTranslog().recoveredOperations());
        assertEquals(translogOps, newShard.recoveryState().getTranslog().totalOperations());
        assertEquals(translogOps, newShard.recoveryState().getTranslog().totalOperationsOnStart());
        updateRoutingEntry(newShard, ShardRoutingHelper.moveToStarted(newShard.routingEntry()));
        assertDocCount(newShard, 3);
        closeShards(newShard);
    }

    public void testRecoverFromStore() throws IOException {
        final IndexShard shard = newStartedShard(true);
        int totalOps = randomInt(10);
        int translogOps = totalOps;
        for (int i = 0; i < totalOps; i++) {
            indexDoc(shard, "_doc", Integer.toString(i));
        }
        if (randomBoolean()) {
            shard.updateLocalCheckpointForShard(shard.shardRouting.allocationId().getId(), totalOps - 1);
            flushShard(shard);
            translogOps = 0;
        }
        String historyUUID = shard.getHistoryUUID();
        IndexShard newShard = reinitShard(shard);
        newShard.markAsRecovering("store");
        recoverFromStore(newShard);
        assertEquals(translogOps, newShard.recoveryState().getTranslog().recoveredOperations());
        assertEquals(translogOps, newShard.recoveryState().getTranslog().totalOperations());
        assertEquals(translogOps, newShard.recoveryState().getTranslog().totalOperationsOnStart());
        assertEquals(100.0f, newShard.recoveryState().getTranslog().recoveredPercent(), 0.01f);
        IndexShardTestCase.updateRoutingEntry(
            newShard,
            newShard.routingEntry().moveToStarted(ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE)
        );
        // check that local checkpoint of new primary is properly tracked after recovery
        assertThat(newShard.getLocalCheckpoint(), equalTo(totalOps - 1L));
        assertThat(
            newShard.getReplicationTracker()
                .getTrackedLocalCheckpointForShard(newShard.routingEntry().allocationId().getId())
                .getLocalCheckpoint(),
            equalTo(totalOps - 1L)
        );
        assertThat(newShard.getMaxSeqNoOfUpdatesOrDeletes(), equalTo(totalOps - 1L));
        assertDocCount(newShard, totalOps);
        assertThat(newShard.getHistoryUUID(), equalTo(historyUUID));
        closeShards(newShard);
    }

    public void testRecoverFromStalePrimaryForceNewHistoryUUID() throws IOException {
        final IndexShard shard = newStartedShard(true);
        int totalOps = randomInt(10);
        for (int i = 0; i < totalOps; i++) {
            indexDoc(shard, "_doc", Integer.toString(i));
        }
        if (randomBoolean()) {
            shard.updateLocalCheckpointForShard(shard.shardRouting.allocationId().getId(), totalOps - 1);
            flushShard(shard);
        }
        String historyUUID = shard.getHistoryUUID();
        final ShardRouting reinitRouting = shardRoutingBuilder(
            shard.shardId(),
            shard.shardRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        ).withRecoverySource(RecoverySource.ExistingStoreRecoverySource.FORCE_STALE_PRIMARY_INSTANCE).build();
        IndexShard newShard = reinitShard(shard, reinitRouting, null);
        newShard.markAsRecovering("store");
        recoverFromStore(newShard);
        IndexShardTestCase.updateRoutingEntry(
            newShard,
            newShard.routingEntry().moveToStarted(ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE)
        );
        assertDocCount(newShard, totalOps);
        assertThat(newShard.getHistoryUUID(), not(equalTo(historyUUID)));
        closeShards(newShard);
    }

    public void testPrimaryHandOffUpdatesLocalCheckpoint() throws IOException {
        final IndexShard primarySource = newStartedShard(true);
        int totalOps = randomInt(10);
        for (int i = 0; i < totalOps; i++) {
            indexDoc(primarySource, "_doc", Integer.toString(i));
        }
        IndexShardTestCase.updateRoutingEntry(
            primarySource,
            primarySource.routingEntry().relocate(randomAlphaOfLength(10), -1, RecoveryPriority.RELOCATION_CAN_REMAIN_NO)
        );
        final ShardRouting primaryTargetRouting = primarySource.routingEntry().getTargetRelocatingShard();
        final IndexShard primaryTarget = newShard(
            primaryTargetRouting,
            DiscoveryNodeUtils.builder(primarySource.routingEntry().currentNodeId()).build()
        );
        updateMappings(primaryTarget, primarySource.indexSettings().getIndexMetadata());
        recoverReplica(primaryTarget, primarySource, true);

        // check that local checkpoint of new primary is properly tracked after primary relocation
        assertThat(primaryTarget.getLocalCheckpoint(), equalTo(totalOps - 1L));
        assertThat(
            primaryTarget.getReplicationTracker()
                .getTrackedLocalCheckpointForShard(primaryTarget.routingEntry().allocationId().getId())
                .getLocalCheckpoint(),
            equalTo(totalOps - 1L)
        );
        assertDocCount(primaryTarget, totalOps);
        closeShards(primarySource, primaryTarget);
    }

    /* This test just verifies that we fill up local checkpoint up to max seen seqID on primary recovery */
    public void testRecoverFromStoreWithNoOps() throws IOException {
        final IndexShard shard = newStartedShard(true);
        indexDoc(shard, "_doc", "0");
        indexDoc(shard, "_doc", "1");
        // start a replica shard and index the second doc
        final IndexShard otherShard = newStartedShard(false);
        updateMappings(otherShard, shard.indexSettings().getIndexMetadata());
        SourceToParse sourceToParse = new SourceToParse("1", new BytesArray("{}"), XContentType.JSON);
        otherShard.applyIndexOperationOnReplica(
            1,
            otherShard.getOperationPrimaryTerm(),
            1,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
            false,
            sourceToParse
        );

        final ShardRouting primaryShardRouting = shard.routingEntry();
        final ShardRouting reinitRouting = ShardRoutingHelper.initWithSameId(
            primaryShardRouting,
            RecoverySource.ExistingStoreRecoverySource.INSTANCE
        );
        IndexShard newShard = reinitShard(otherShard, reinitRouting, null);
        newShard.markAsRecovering("store");
        recoverFromStore(newShard);
        assertEquals(1, newShard.recoveryState().getTranslog().recoveredOperations());
        assertEquals(1, newShard.recoveryState().getTranslog().totalOperations());
        assertEquals(1, newShard.recoveryState().getTranslog().totalOperationsOnStart());
        assertEquals(100.0f, newShard.recoveryState().getTranslog().recoveredPercent(), 0.01f);
        try (Translog.Snapshot snapshot = getTranslog(newShard).newSnapshot()) {
            Translog.Operation operation;
            int numNoops = 0;
            while ((operation = snapshot.next()) != null) {
                if (operation.opType() == Translog.Operation.Type.NO_OP) {
                    numNoops++;
                    assertEquals(newShard.getPendingPrimaryTerm(), operation.primaryTerm());
                    assertEquals(0, operation.seqNo());
                }
            }
            assertEquals(1, numNoops);
        }
        IndexShardTestCase.updateRoutingEntry(
            newShard,
            newShard.routingEntry().moveToStarted(ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE)
        );
        assertDocCount(newShard, 1);
        assertDocCount(shard, 2);

        for (int i = 0; i < 2; i++) {
            final ShardRouting loopReinitRouting = ShardRoutingHelper.initWithSameId(
                primaryShardRouting,
                RecoverySource.ExistingStoreRecoverySource.INSTANCE
            );
            newShard = reinitShard(newShard, loopReinitRouting, null);
            newShard.markAsRecovering("store");
            recoverFromStore(newShard);
            try (Translog.Snapshot snapshot = getTranslog(newShard).newSnapshot()) {
                assertThat(snapshot.totalOperations(), equalTo(newShard.indexSettings.isSoftDeleteEnabled() ? 0 : 2));
            }
        }
        closeShards(newShard, shard);
    }

    public void testRecoverFromCleanStore() throws IOException {
        final IndexShard shard = newStartedShard(true);
        indexDoc(shard, "_doc", "0");
        if (randomBoolean()) {
            flushShard(shard);
        }
        final ShardRouting shardRouting = shard.routingEntry();
        final ShardRouting reinitRouting = ShardRoutingHelper.initWithSameId(
            shardRouting,
            RecoverySource.EmptyStoreRecoverySource.INSTANCE
        );
        IndexShard newShard = reinitShard(shard, reinitRouting, null);

        newShard.markAsRecovering("store");
        recoverFromStore(newShard);
        assertEquals(0, newShard.recoveryState().getTranslog().recoveredOperations());
        assertEquals(0, newShard.recoveryState().getTranslog().totalOperations());
        assertEquals(0, newShard.recoveryState().getTranslog().totalOperationsOnStart());
        assertEquals(100.0f, newShard.recoveryState().getTranslog().recoveredPercent(), 0.01f);
        IndexShardTestCase.updateRoutingEntry(
            newShard,
            newShard.routingEntry().moveToStarted(ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE)
        );
        assertDocCount(newShard, 0);
        closeShards(newShard);
    }

    public void testFailIfIndexNotPresentInRecoverFromStore() throws Exception {
        final IndexShard shard = newStartedShard(true);
        indexDoc(shard, "_doc", "0");
        if (randomBoolean()) {
            flushShard(shard);
        }

        Store store = shard.store();
        store.incRef();
        closeShards(shard);
        cleanLuceneIndex(store.directory());
        store.decRef();
        IndexShard newShard = reinitShard(shard);
        ShardRouting routing = newShard.routingEntry();
        newShard.markAsRecovering("store");
        try {
            recoverFromStore(newShard);
            fail("index not there!");
        } catch (IndexShardRecoveryException ex) {
            assertTrue(ex.getMessage().contains("failed to fetch index version after copying it over"));
        }

        routing = routing.moveToUnassigned(
            new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "because I say so"),
            RecoveryPriority.UNASSIGNED_EXPECTED
        );
        routing = ShardRoutingHelper.initialize(routing, newShard.routingEntry().currentNodeId());
        assertTrue("it's already recovering, we should ignore new ones", newShard.ignoreRecoveryAttempt());
        try {
            newShard.markAsRecovering("store");
            fail("we are already recovering, can't mark again");
        } catch (IllegalIndexShardStateException e) {
            // OK!
        }

        final ShardRouting reinitRouting = ShardRoutingHelper.initWithSameId(routing, RecoverySource.EmptyStoreRecoverySource.INSTANCE);
        newShard = reinitShard(newShard, reinitRouting, null);
        newShard.markAsRecovering("store");
        recoverFromStore(newShard);

        IndexShardTestCase.updateRoutingEntry(
            newShard,
            newShard.routingEntry().moveToStarted(ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE)
        );
        assertDocCount(newShard, 0);
        // we can't issue this request through a client because of the inconsistencies we created with the cluster state
        // doing it directly instead
        indexDoc(newShard, "_doc", "0");
        newShard.refresh("test");
        assertDocCount(newShard, 1);

        closeShards(newShard);
    }

    /// A failed store recovery is only aborted (and not reported to the master) if this shard was closed, since whoever
    /// closed it is responsible for informing the master. An [IndexShardClosedException] about some other shard, such as
    /// a reshard split source on a remote node, must still be reported, otherwise this shard is left initializing forever.
    /// See #161494.
    public void testStoreRecoveryFailureIsOnlyAbortedIfShardIsClosed() throws Exception {
        final var closeShardDuringRecovery = randomBoolean();
        final var indexName = randomIndexName();
        final var indexUuid = randomUUID();
        final var shardId = new ShardId(indexName, indexUuid, 0);
        final var shardRouting = shardRoutingBuilder(shardId, "node", true, ShardRoutingState.INITIALIZING).withRecoverySource(
            RecoverySource.EmptyStoreRecoverySource.INSTANCE
        ).build();
        final var dataPath = new NodeEnvironment.DataPath(createTempDir());
        final var shardPath = new ShardPath(false, dataPath.resolve(shardId), dataPath.resolve(shardId), shardId);
        final var metadata = IndexMetadata.builder(shardRouting.getIndexName())
            .settings(indexSettings(IndexVersion.current(), 1, 0).build())
            .primaryTerm(0, 1)
            .build();

        final var recoveryFailure = randomFrom(
            new IndexShardRecoveryException(
                shardId,
                "failed to recover from gateway",
                new RemoteTransportException("simulated", new IndexShardClosedException(new ShardId(indexName, indexUuid, 1)))
            ),
            new IndexShardClosedException(new ShardId(indexName, randomUUID(), 1)),
            new ElasticsearchException("simulated"),
            new AlreadyClosedException("simulated")
        );

        final var shard = newShard(
            shardRouting,
            null,
            shardPath,
            metadata,
            null,
            null,
            new InternalEngineFactory(),
            NOOP_GCP_SYNCER,
            RetentionLeaseSyncer.EMPTY,
            new IndexEventListener() {
                @Override
                public void beforeIndexShardRecovery(IndexShard indexShard, IndexSettings indexSettings, ActionListener<Void> listener) {
                    ActionListener.run(listener, l -> {
                        if (closeShardDuringRecovery) {
                            closeShardNoCheck(indexShard);
                        }
                        l.onFailure(recoveryFailure);
                    });
                }
            }
        );

        final var failureStrategyFuture = new PlainActionFuture<FailureStrategy>();
        final var recoveryListener = new RecoveryListener() {
            @Override
            public void onRecoveryDone(
                RecoveryState state,
                ShardLongFieldRange timestampMillisFieldRange,
                ShardLongFieldRange eventIngestedMillisFieldRange
            ) {
                failureStrategyFuture.onFailure(new IllegalStateException("recovery should have failed"));
            }

            @Override
            public void onRecoveryFailure(RecoveryFailedException e, FailureStrategy failureStrategy) {
                failureStrategyFuture.onResponse(failureStrategy);
            }
        };
        threadPool.generic().execute(() -> shard.startRecovery(null, recoveryListener, null, (mapping, l) -> l.onResponse(null), null, 0L));

        assertThat(safeGet(failureStrategyFuture), equalTo(closeShardDuringRecovery ? FailureStrategy.ABORT : FailureStrategy.FAIL_SEND));
        closeShards(shard);
    }

    public void testRecoverFromStoreRemoveStaleOperations() throws Exception {
        final IndexShard shard = newStartedShard(false);
        final String indexName = shard.shardId().getIndexName();
        // Index #0, index #1
        shard.applyIndexOperationOnReplica(
            0,
            primaryTerm,
            1,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
            false,
            new SourceToParse("doc-0", new BytesArray("{}"), XContentType.JSON)
        );
        flushShard(shard);
        shard.updateGlobalCheckpointOnReplica(0, "test"); // stick the global checkpoint here.
        shard.applyIndexOperationOnReplica(
            1,
            primaryTerm,
            1,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
            false,
            new SourceToParse("doc-1", new BytesArray("{}"), XContentType.JSON)
        );
        flushShard(shard);
        assertThat(getShardDocIDs(shard), containsInAnyOrder("doc-0", "doc-1"));
        shard.getEngine().rollTranslogGeneration();
        shard.markSeqNoAsNoop(1, primaryTerm, "test");
        shard.applyIndexOperationOnReplica(
            2,
            primaryTerm,
            1,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
            false,
            new SourceToParse("doc-2", new BytesArray("{}"), XContentType.JSON)
        );
        flushShard(shard);
        assertThat(getShardDocIDs(shard), containsInAnyOrder("doc-0", "doc-1", "doc-2"));
        closeShard(shard, false);
        // Recovering from store should discard doc #1
        final ShardRouting replicaRouting = shard.routingEntry();
        final IndexMetadata newShardIndexMetadata = IndexMetadata.builder(shard.indexSettings().getIndexMetadata())
            .primaryTerm(replicaRouting.shardId().id(), shard.getOperationPrimaryTerm() + 1)
            .build();
        closeShards(shard);
        ShardRouting newShardRouting = shardRoutingBuilder(
            replicaRouting.shardId(),
            replicaRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        ).withRecoverySource(RecoverySource.ExistingStoreRecoverySource.INSTANCE).build();
        IndexShard newShard = newShard(
            newShardRouting,
            null,
            shard.shardPath(),
            newShardIndexMetadata,
            null,
            null,
            shard.getEngineFactory(),
            shard.getGlobalCheckpointSyncer(),
            shard.getRetentionLeaseSyncer(),
            IndexEventListener.NOOP
        );
        newShard.markAsRecovering("store");
        recoverFromStore(newShard);
        assertThat(getShardDocIDs(newShard), containsInAnyOrder("doc-0", "doc-2"));
        closeShards(newShard);
    }

    public void testRecoveryFailsAfterMovingToRelocatedState() throws IOException {
        final IndexShard shard = newStartedShard(true);
        ShardRouting origRouting = shard.routingEntry();
        assertThat(shard.state(), equalTo(IndexShardState.STARTED));
        ShardRouting inRecoveryRouting = ShardRoutingHelper.relocate(origRouting, "some_node", RecoveryPriority.RELOCATE_REBALANCING);
        IndexShardTestCase.updateRoutingEntry(shard, inRecoveryRouting);
        blockingCallRelocated(shard, inRecoveryRouting, (primaryContext, listener) -> listener.onResponse(null));
        assertTrue(shard.isRelocatedPrimary());
        try {
            IndexShardTestCase.updateRoutingEntry(shard, origRouting);
            fail("Expected IndexShardRelocatedException");
        } catch (IndexShardRelocatedException expected) {}

        closeShards(shard);
    }

    public void testRestoreShard() throws IOException {
        final IndexShard source = newStartedShard(true);
        IndexShard target = newStartedShard(true);

        indexDoc(source, "_doc", "0");
        EngineTestCase.generateNewSeqNo(source.getEngine()); // create a gap in the history
        indexDoc(source, "_doc", "2");
        if (randomBoolean()) {
            source.refresh("test");
        }
        indexDoc(target, "_doc", "1");
        target.refresh("test");
        assertDocs(target, "1");
        flushShard(source); // only flush source
        ShardRouting routing = ShardRoutingHelper.initWithSameId(
            target.routingEntry(),
            RecoverySource.ExistingStoreRecoverySource.INSTANCE
        );
        final Snapshot snapshot = new Snapshot("foo", new SnapshotId("bar", UUIDs.randomBase64UUID()));
        routing = ShardRoutingHelper.newWithRestoreSource(
            routing,
            new RecoverySource.SnapshotRecoverySource(
                UUIDs.randomBase64UUID(),
                snapshot,
                IndexVersion.current(),
                new IndexId("test", UUIDs.randomBase64UUID(random()))
            )
        );
        target = reinitShard(target, routing, null);
        Store sourceStore = source.store();
        Store targetStore = target.store();

        target.markAsRecovering("store");
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        target.restoreFromRepository(new RestoreOnlyRepository(randomProjectIdOrDefault(), "test") {
            @Override
            public void restoreShard(
                Store store,
                SnapshotId snapshotId,
                IndexId indexId,
                ShardId snapshotShardId,
                RecoveryState recoveryState,
                ActionListener<Void> listener
            ) {
                ActionListener.completeWith(listener, () -> {
                    cleanLuceneIndex(targetStore.directory());
                    for (String file : sourceStore.directory().listAll()) {
                        if (file.equals("write.lock") || file.startsWith("extra")) {
                            continue;
                        }
                        targetStore.directory().copyFrom(sourceStore.directory(), file, file, IOContext.DEFAULT);
                    }
                    recoveryState.getIndex().setFileDetailsComplete();
                    return null;
                });
            }
        }, future);
        future.actionGet(); // Fail test on throw
        assertThat(target.getLocalCheckpoint(), equalTo(2L));
        assertThat(target.seqNoStats().getMaxSeqNo(), equalTo(2L));
        assertThat(target.seqNoStats().getGlobalCheckpoint(), equalTo(0L));
        IndexShardTestCase.updateRoutingEntry(target, routing.moveToStarted(ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE));
        assertThat(
            target.getReplicationTracker()
                .getTrackedLocalCheckpointForShard(target.routingEntry().allocationId().getId())
                .getLocalCheckpoint(),
            equalTo(2L)
        );
        assertThat(target.seqNoStats().getGlobalCheckpoint(), equalTo(2L));

        assertDocs(target, "0", "2");

        closeShard(source, false);
        closeShards(target);
    }

    public void testReaderWrapperIsUsed() throws IOException {
        IndexShard shard = newStartedShard(true);
        indexDoc(shard, "_doc", "0", "{\"foo\" : \"bar\"}");
        indexDoc(shard, "_doc", "1", "{\"foobar\" : \"bar\"}");
        shard.refresh("test");

        try (Engine.GetResult getResult = shard.get(new Engine.Get(false, false, "1"), SplitShardCountSummary.IRRELEVANT)) {
            assertTrue(getResult.exists());
            assertNotNull(getResult.searcher());
        }
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            TopDocs search = searcher.search(new TermQuery(new Term("foo", "bar")), 10);
            assertEquals(search.totalHits.value(), 1);
            search = searcher.search(new TermQuery(new Term("foobar", "bar")), 10);
            assertEquals(search.totalHits.value(), 1);
        }
        CheckedFunction<DirectoryReader, DirectoryReader, IOException> wrapper = reader -> new FieldMaskingReader("foo", reader);
        closeShards(shard);
        ShardRouting newShardRouting = ShardRoutingHelper.initWithSameId(
            shard.routingEntry(),
            RecoverySource.ExistingStoreRecoverySource.INSTANCE
        );
        IndexShard newShard = newShard(
            newShardRouting,
            null,
            shard.shardPath(),
            shard.indexSettings().getIndexMetadata(),
            null,
            wrapper,
            new InternalEngineFactory(),
            NOOP_GCP_SYNCER,
            RetentionLeaseSyncer.EMPTY,
            IndexEventListener.NOOP
        );

        recoverShardFromStore(newShard);

        try (Engine.Searcher searcher = newShard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            TopDocs search = searcher.search(new TermQuery(new Term("foo", "bar")), 10);
            assertEquals(search.totalHits.value(), 0);
            search = searcher.search(new TermQuery(new Term("foobar", "bar")), 10);
            assertEquals(search.totalHits.value(), 1);
        }
        try (Engine.GetResult getResult = newShard.get(new Engine.Get(false, false, "1"), SplitShardCountSummary.IRRELEVANT)) {
            assertTrue(getResult.exists());
            assertNotNull(getResult.searcher()); // make sure get uses the wrapped reader
            assertTrue(getResult.searcher().getIndexReader() instanceof FieldMaskingReader);
        }

        closeShards(newShard);
    }

    public void testReaderWrapperWorksWithGlobalOrdinals() throws IOException {
        CheckedFunction<DirectoryReader, DirectoryReader, IOException> wrapper = reader -> new FieldMaskingReader("foo", reader);

        Settings settings = indexSettings(IndexVersion.current(), 1, 0).build();
        IndexMetadata metadata = IndexMetadata.builder("test").putMapping("""
            { "properties": { "foo":  { "type": "text", "fielddata": true }}}""").settings(settings).primaryTerm(0, 1).build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, wrapper);
        recoverShardFromStore(shard);
        indexDoc(shard, "_doc", "0", "{\"foo\" : \"bar\"}");
        shard.refresh("created segment 1");
        indexDoc(shard, "_doc", "1", "{\"foobar\" : \"bar\"}");
        shard.refresh("created segment 2");

        // test global ordinals are evicted
        MappedFieldType foo = shard.mapperService().fieldType("foo");
        IndicesFieldDataCache indicesFieldDataCache = new IndicesFieldDataCache(
            shard.indexSettings.getNodeSettings(),
            new IndexFieldDataCache.Listener() {}
        );
        IndexFieldDataService indexFieldDataService = new IndexFieldDataService(
            shard.indexSettings,
            indicesFieldDataCache,
            new NoneCircuitBreakerService()
        );
        IndexFieldData.Global<?> ifd = indexFieldDataService.getForField(foo, FieldDataContext.noRuntimeFields("test", "test"));
        FieldDataStats before = shard.fieldData().stats("foo");
        assertThat(before.getMemorySizeInBytes(), equalTo(0L));
        FieldDataStats after = null;
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            assertThat("we have to have more than one segment", searcher.getDirectoryReader().leaves().size(), greaterThan(1));
            ifd.loadGlobal(searcher.getDirectoryReader());
            after = shard.fieldData().stats("foo");
            assertEquals(after.getEvictions(), before.getEvictions());
            // If a field doesn't exist an empty IndexFieldData is returned and that isn't cached:
            assertThat(after.getMemorySizeInBytes(), equalTo(0L));
        }
        assertEquals(shard.fieldData().stats("foo").getEvictions(), before.getEvictions());
        assertEquals(shard.fieldData().stats("foo").getMemorySizeInBytes(), after.getMemorySizeInBytes());
        shard.flush(new FlushRequest().force(true).waitIfOngoing(true));
        shard.refresh("test");
        assertEquals(shard.fieldData().stats("foo").getMemorySizeInBytes(), before.getMemorySizeInBytes());
        assertEquals(shard.fieldData().stats("foo").getEvictions(), before.getEvictions());

        closeShards(shard);
    }

    public void testIndexingOperationListenersIsInvokedOnRecovery() throws IOException {
        IndexShard shard = newStartedShard(true);
        indexDoc(shard, "_doc", "0", "{\"foo\" : \"bar\"}");
        deleteDoc(shard, "0");
        indexDoc(shard, "_doc", "1", "{\"foo\" : \"bar\"}");
        shard.refresh("test");

        final AtomicInteger preIndex = new AtomicInteger();
        final AtomicInteger postIndex = new AtomicInteger();
        final AtomicInteger preDelete = new AtomicInteger();
        final AtomicInteger postDelete = new AtomicInteger();
        IndexingOperationListener listener = new IndexingOperationListener() {
            @Override
            public Engine.Index preIndex(ShardId shardId, Engine.Index operation) {
                preIndex.incrementAndGet();
                return operation;
            }

            @Override
            public void postIndex(ShardId shardId, Engine.Index index, Engine.IndexResult result) {
                postIndex.incrementAndGet();
            }

            @Override
            public Engine.Delete preDelete(ShardId shardId, Engine.Delete delete) {
                preDelete.incrementAndGet();
                return delete;
            }

            @Override
            public void postDelete(ShardId shardId, Engine.Delete delete, Engine.DeleteResult result) {
                postDelete.incrementAndGet();

            }
        };
        final IndexShard newShard = reinitShard(shard, listener);
        recoverShardFromStore(newShard);
        IndexingStats indexingStats = newShard.indexingStats();
        // ensure we are not influencing the indexing stats
        assertEquals(0, indexingStats.getTotal().getDeleteCount());
        assertEquals(0, indexingStats.getTotal().getDeleteCurrent());
        assertEquals(0, indexingStats.getTotal().getIndexCount());
        assertEquals(0, indexingStats.getTotal().getIndexCurrent());
        assertEquals(0, indexingStats.getTotal().getIndexFailedCount());
        assertEquals(2, preIndex.get());
        assertEquals(2, postIndex.get());
        assertEquals(1, preDelete.get());
        assertEquals(1, postDelete.get());

        closeShards(newShard);
    }

    public void testSearchIsReleaseIfWrapperFails() throws IOException {
        IndexShard shard = newStartedShard(true);
        indexDoc(shard, "_doc", "0", "{\"foo\" : \"bar\"}");
        shard.refresh("test");
        CheckedFunction<DirectoryReader, DirectoryReader, IOException> wrapper = reader -> { throw new RuntimeException("boom"); };

        closeShards(shard);
        ShardRouting newShardRouting = ShardRoutingHelper.initWithSameId(
            shard.routingEntry(),
            RecoverySource.ExistingStoreRecoverySource.INSTANCE
        );
        IndexShard newShard = newShard(
            newShardRouting,
            null,
            shard.shardPath(),
            shard.indexSettings().getIndexMetadata(),
            null,
            wrapper,
            new InternalEngineFactory(),
            NOOP_GCP_SYNCER,
            RetentionLeaseSyncer.EMPTY,
            IndexEventListener.NOOP
        );

        recoverShardFromStore(newShard);

        try {
            newShard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT);
            fail("exception expected");
        } catch (RuntimeException ex) {
            //
        }
        closeShards(newShard);
    }

    public void testTranslogRecoverySyncsTranslog() throws IOException {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(primary);

        indexDoc(primary, "_doc", "0", "{\"foo\" : \"bar\"}");
        IndexShard replica = newShard(primary.shardId(), false, "n2", metadata, null);
        recoverReplica(
            replica,
            primary,
            (shard, discoveryNode) -> new RecoveryTarget(shard, discoveryNode, 0L, null, null, recoveryListener) {
                @Override
                public void indexTranslogOperations(
                    final List<Translog.Operation> operations,
                    final int totalTranslogOps,
                    final long maxSeenAutoIdTimestamp,
                    final long maxSeqNoOfUpdatesOrDeletes,
                    final RetentionLeases retentionLeases,
                    final long mappingVersion,
                    final ActionListener<Long> listener
                ) {
                    super.indexTranslogOperations(
                        operations,
                        totalTranslogOps,
                        maxSeenAutoIdTimestamp,
                        maxSeqNoOfUpdatesOrDeletes,
                        retentionLeases,
                        mappingVersion,
                        listener.delegateFailureAndWrap((l, r) -> {
                            assertFalse(replica.isSyncNeeded());
                            l.onResponse(r);
                        })
                    );
                }
            },
            true,
            true
        );

        closeShards(primary, replica);
    }

    public void testRecoverFromTranslog() throws IOException {
        Settings settings = indexSettings(IndexVersion.current(), 1, 1).build();
        IndexMetadata metadata = IndexMetadata.builder("test")
            .putMapping("""
                { "properties": { "foo":  { "type": "text"}}}""")
            .settings(settings)
            .primaryTerm(0, randomLongBetween(1, Long.MAX_VALUE))
            .build();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        List<Translog.Index> operations = new ArrayList<>();
        int numTotalEntries = randomIntBetween(0, 10);
        int numCorruptEntries = 0;
        for (int i = 0; i < numTotalEntries; i++) {
            if (randomBoolean()) {
                operations.add(
                    new Translog.Index(
                        "1",
                        0,
                        primary.getPendingPrimaryTerm(),
                        1,
                        new BytesArray("{\"foo\" : \"bar\"}".getBytes(StandardCharsets.UTF_8)),
                        null,
                        -1
                    )
                );
            } else {
                // corrupt entry
                operations.add(
                    new Translog.Index(
                        "2",
                        1,
                        primary.getPendingPrimaryTerm(),
                        1,
                        new BytesArray("{\"foo\" : \"bar}".getBytes(StandardCharsets.UTF_8)),
                        null,
                        -1
                    )
                );
                numCorruptEntries++;
            }
        }
        Translog.Snapshot snapshot = TestTranslog.newSnapshotFromOperations(operations);
        primary.markAsRecovering("store");
        recoverFromStore(primary);

        primary.recoveryState().getTranslog().totalOperations(snapshot.totalOperations());
        primary.recoveryState().getTranslog().totalOperationsOnStart(snapshot.totalOperations());
        primary.state = IndexShardState.RECOVERING; // translog recovery on the next line would otherwise fail as we are in POST_RECOVERY
        primary.runTranslogRecovery(
            primary.getEngine(),
            snapshot,
            Engine.Operation.Origin.LOCAL_TRANSLOG_RECOVERY,
            primary.recoveryState().getTranslog()::incrementRecoveredOperations
        );
        assertThat(primary.recoveryState().getTranslog().recoveredOperations(), equalTo(numTotalEntries - numCorruptEntries));

        closeShards(primary);
    }

    public void testTranslogReplayUsesMeteringParserDecoratorOfEngine() throws IOException {
        Settings settings = indexSettings(IndexVersion.current(), 1, 1).build();
        IndexMetadata metadata = IndexMetadata.builder("test")
            .putMapping("""
                { "properties": { "foo":  { "type": "text"}}}""")
            .settings(settings)
            .primaryTerm(0, randomLongBetween(1, Long.MAX_VALUE))
            .build();
        ShardId shardId = new ShardId(metadata.getIndex(), 0);
        ShardRouting routing = shardRoutingBuilder(shardId, "n1", true, ShardRoutingState.INITIALIZING).withRecoverySource(
            RecoverySource.EmptyStoreRecoverySource.INSTANCE
        ).build();

        final long meteredSize = randomLongBetween(1, 1000);
        final List<Long> normalizedSizes = new CopyOnWriteArrayList<>();
        EngineFactory engineFactory = config -> new InternalEngine(config) {
            @Override
            public XContentMeteringParserDecorator newMeteringParserDecorator() {
                return new XContentMeteringParserDecorator() {
                    @Override
                    public long meteredDocumentSize() {
                        return meteredSize;
                    }

                    @Override
                    public XContentParser decorate(XContentParser xContentParser, Mapping mapping) {
                        return xContentParser;
                    }
                };
            }

            @Override
            public IndexResult index(Index index) throws IOException {
                normalizedSizes.add(index.parsedDoc().getNormalizedSize());
                return super.index(index);
            }
        };
        IndexShard primary = newShard(routing, null, metadata, null, engineFactory);
        Translog.Snapshot snapshot = TestTranslog.newSnapshotFromOperations(
            List.of(
                new Translog.Index(
                    "1",
                    0,
                    primary.getPendingPrimaryTerm(),
                    1,
                    new BytesArray("{\"foo\" : \"bar\"}".getBytes(StandardCharsets.UTF_8)),
                    null,
                    -1
                )
            )
        );
        primary.markAsRecovering("store");
        recoverFromStore(primary);

        primary.recoveryState().getTranslog().totalOperations(snapshot.totalOperations());
        primary.recoveryState().getTranslog().totalOperationsOnStart(snapshot.totalOperations());
        primary.state = IndexShardState.RECOVERING; // translog recovery on the next line would otherwise fail as we are in POST_RECOVERY
        primary.runTranslogRecovery(
            primary.getEngine(),
            snapshot,
            Engine.Operation.Origin.LOCAL_TRANSLOG_RECOVERY,
            primary.recoveryState().getTranslog()::incrementRecoveredOperations
        );

        // the replayed document is parsed with the decorator provided by the engine
        assertThat(normalizedSizes, equalTo(List.of(meteredSize)));

        closeShards(primary);
    }

    public void testShardActiveDuringInternalRecovery() throws IOException {
        boolean isPrimary = randomBoolean();
        IndexShard shard = newStartedShard(isPrimary);
        indexDoc(shard, "_doc", "0");
        shard = reinitShard(shard);
        shard.markAsRecovering("for testing");
        // Shard is still inactive since we haven't started recovering yet
        assertFalse(shard.isActive());
        shard.prepareForIndexRecovery();
        // Shard is still inactive since we haven't started recovering yet
        assertFalse(shard.isActive());
        shard.recoveryState().getIndex().setFileDetailsComplete();
        safeAwait(shard::openEngineAndRecoverFromTranslog);
        // Shard should now be active since we did recover:
        assertTrue(shard.isActive());
        closeShards(shard);
    }

    public void testOpenEngineAndSkipTranslogRecoveryWithKnownLastCommit() throws IOException {
        IndexShard shard = newStartedShard(false);
        indexDoc(shard, "_doc", "0");
        flushShard(shard);
        final SegmentInfos segmentInfos = shard.store().readLastCommittedSegmentsInfo();
        // a different translog UUID shows that the given last commit is used rather than the one read from the store
        final boolean knownLastCommitMatches = randomBoolean();
        final Map<String, String> userData = new HashMap<>(segmentInfos.getUserData());
        if (knownLastCommitMatches == false) {
            userData.put(Translog.TRANSLOG_UUID_KEY, UUIDs.randomBase64UUID());
        }
        final var lastCommit = new IndexShard.LastCommitInfo(segmentInfos.getGeneration(), userData, segmentInfos.getCommitLuceneVersion());

        shard = reinitShard(shard);
        assertThat(shard.routingEntry().recoverySource().getType(), equalTo(RecoverySource.Type.PEER));
        shard.markAsRecovering("for testing");
        shard.prepareForIndexRecovery();
        shard.recoveryState().getIndex().setFileDetailsComplete();
        shard.recoveryState().setStage(RecoveryState.Stage.VERIFY_INDEX);
        shard.recoveryState().setStage(RecoveryState.Stage.TRANSLOG);

        // the given last commit must be the last commit of the store
        final var otherGeneration = new IndexShard.LastCommitInfo(
            segmentInfos.getGeneration() + randomFrom(-1, 1),
            segmentInfos.getUserData(),
            segmentInfos.getCommitLuceneVersion()
        );
        final IndexShard shardWithOtherGeneration = shard;
        expectThrows(AssertionError.class, () -> shardWithOtherGeneration.openEngineAndSkipTranslogRecovery(otherGeneration));

        if (knownLastCommitMatches) {
            shard.openEngineAndSkipTranslogRecovery(lastCommit);
            assertNotNull(shard.getEngineOrNull());
        } else {
            final IndexShard recoveringShard = shard;
            expectThrows(TranslogCorruptedException.class, () -> recoveringShard.openEngineAndSkipTranslogRecovery(lastCommit));
        }
        closeShards(shard);
    }

    public void testShardActiveDuringPeerRecovery() throws IOException {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(primary);

        indexDoc(primary, "_doc", "0", "{\"foo\" : \"bar\"}");
        IndexShard replica = newShard(primary.shardId(), false, "n2", metadata, null);
        replica.markAsRecovering("for testing");
        // Shard is still inactive since we haven't started recovering yet
        assertFalse(replica.isActive());
        recoverReplica(
            replica,
            primary,
            (shard, discoveryNode) -> new RecoveryTarget(shard, discoveryNode, 0L, null, null, recoveryListener) {
                @Override
                public void indexTranslogOperations(
                    final List<Translog.Operation> operations,
                    final int totalTranslogOps,
                    final long maxAutoIdTimestamp,
                    final long maxSeqNoOfUpdatesOrDeletes,
                    final RetentionLeases retentionLeases,
                    final long mappingVersion,
                    final ActionListener<Long> listener
                ) {
                    super.indexTranslogOperations(
                        operations,
                        totalTranslogOps,
                        maxAutoIdTimestamp,
                        maxSeqNoOfUpdatesOrDeletes,
                        retentionLeases,
                        mappingVersion,
                        listener.delegateFailureAndWrap((l, checkpoint) -> {
                            l.onResponse(checkpoint);
                            // Shard should now be active since we did recover:
                            assertTrue(replica.isActive());
                        })
                    );
                }
            },
            false,
            true
        );

        closeShards(primary, replica);
    }

    public void testRefreshListenersDuringPeerRecovery() throws IOException {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(primary);

        indexDoc(primary, "_doc", "0", "{\"foo\" : \"bar\"}");
        Consumer<IndexShard> assertListenerCalled = shard -> {
            AtomicBoolean called = new AtomicBoolean();
            shard.addRefreshListener(null, forced -> {
                assertFalse(forced);
                called.set(true);
            });

            PlainActionFuture<Void> listener = new PlainActionFuture<>();
            shard.addRefreshListener(10, randomBoolean(), listener);
            expectThrows(IllegalIndexShardStateException.class, listener::actionGet);
        };
        IndexShard replica = newShard(primary.shardId(), false, "n2", metadata, null);
        replica.markAsRecovering("for testing");
        assertListenerCalled.accept(replica);
        recoverReplica(
            replica,
            primary,
            (shard, discoveryNode) -> new RecoveryTarget(shard, discoveryNode, 0L, null, null, recoveryListener) {
                // we're only checking that listeners are called when the engine is open, before there is no point
                @Override
                public void prepareForTranslogOperations(int totalTranslogOps, ActionListener<Void> listener) {
                    super.prepareForTranslogOperations(totalTranslogOps, listener.delegateFailureAndWrap((l, r) -> {
                        assertListenerCalled.accept(replica);
                        l.onResponse(r);
                    }));
                }

                @Override
                public void indexTranslogOperations(
                    final List<Translog.Operation> operations,
                    final int totalTranslogOps,
                    final long maxAutoIdTimestamp,
                    final long maxSeqNoOfUpdatesOrDeletes,
                    final RetentionLeases retentionLeases,
                    final long mappingVersion,
                    final ActionListener<Long> listener
                ) {
                    super.indexTranslogOperations(
                        operations,
                        totalTranslogOps,
                        maxAutoIdTimestamp,
                        maxSeqNoOfUpdatesOrDeletes,
                        retentionLeases,
                        mappingVersion,
                        listener.delegateFailureAndWrap((l, r) -> {
                            assertListenerCalled.accept(replica);
                            l.onResponse(r);
                        })
                    );
                }

                @Override
                public void finalizeRecovery(long globalCheckpoint, long trimAboveSeqNo, ActionListener<Void> listener) {
                    super.finalizeRecovery(globalCheckpoint, trimAboveSeqNo, listener.delegateFailureAndWrap((l, r) -> {
                        assertListenerCalled.accept(replica);
                        l.onResponse(r);
                    }));
                }
            },
            false,
            true
        );

        closeShards(primary, replica);
    }

    public void testWaitForEngineListener() throws IOException {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);

        AtomicBoolean called = new AtomicBoolean(false);
        primary.waitForEngineOrClosedShard(ActionListener.running(() -> called.set(true)));
        assertThat("listener should not have been called yet", called.get(), equalTo(false));

        recoverShardFromStore(primary);
        assertThat("listener should have been called", called.get(), equalTo(true));

        closeShards(primary);
    }

    public void testWaitForClosedListener() throws IOException {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);

        AtomicBoolean called = new AtomicBoolean(false);
        primary.waitForEngineOrClosedShard(ActionListener.running(() -> called.set(true)));
        assertThat("listener should not have been called yet", called.get(), equalTo(false));

        closeShards(primary);
        assertThat("listener should have been called", called.get(), equalTo(true));
    }

    public void testWaitForSearchReadyListener() throws Exception {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);

        AtomicBoolean called = new AtomicBoolean(false);
        primary.waitForSearchReady(ActionListener.running(() -> called.set(true)));
        assertThat("listener should not have been called yet", called.get(), equalTo(false));

        recoverShardFromStore(primary);
        assertBusy(() -> assertThat("listener should have been called after recovery", called.get(), equalTo(true)));

        closeShards(primary);
    }

    public void testWaitForSearchReadyOnClose() throws Exception {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);

        AtomicBoolean called = new AtomicBoolean(false);
        AtomicBoolean failed = new AtomicBoolean(false);
        primary.waitForSearchReady(ActionListener.wrap(v -> called.set(true), e -> failed.set(true)));
        assertThat("listener should not have been called yet", called.get(), equalTo(false));

        closeShards(primary);
        assertBusy(() -> assertThat("listener should have failed on close", failed.get(), equalTo(true)));
        assertThat("listener should not have succeeded", called.get(), equalTo(false));
    }

    public void testWaitForSearchReadyWhenAlreadyStarted() throws IOException {
        IndexShard primary = newStartedShard(true);

        AtomicBoolean called = new AtomicBoolean(false);
        primary.waitForSearchReady(ActionListener.running(() -> called.set(true)));
        assertThat("listener should have been called immediately for a started shard", called.get(), equalTo(true));

        closeShards(primary);
    }

    public void testWaitForSearchReadyMultipleListeners() throws Exception {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);

        int listenerCount = randomIntBetween(2, 10);
        AtomicInteger completedCount = new AtomicInteger(0);
        for (int i = 0; i < listenerCount; i++) {
            primary.waitForSearchReady(ActionListener.running(completedCount::incrementAndGet));
        }
        assertThat("no listeners should have been called yet", completedCount.get(), equalTo(0));

        recoverShardFromStore(primary);
        assertBusy(() -> assertThat("all listeners should have been called", completedCount.get(), equalTo(listenerCount)));

        closeShards(primary);
    }

    private static void assertOverCapRejection(IndexShard.SearchReadyGate gate, ThreadContext threadContext) {
        assertOverCapRejection(gate, threadContext, "expected EsRejectedExecutionException");
    }

    private static void assertOverCapRejection(IndexShard.SearchReadyGate gate, ThreadContext threadContext, String reason) {
        AtomicReference<Exception> rejection = new AtomicReference<>();
        gate.addListener(ActionListener.wrap(v -> fail("expected rejection"), rejection::set), threadContext);
        assertThat(reason, rejection.get(), instanceOf(EsRejectedExecutionException.class));
    }

    public void testSearchReadyGateRejectsWhenPendingCapExceeded() {
        int maxPending = 4;
        IndexShard.SearchReadyGate gate = new IndexShard.SearchReadyGate(() -> maxPending, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);

        AtomicInteger parked = new AtomicInteger();
        for (int i = 0; i < maxPending; i++) {
            gate.addListener(ActionListener.running(parked::incrementAndGet), threadContext);
        }
        assertThat("no parked listener should have fired yet", parked.get(), equalTo(0));

        assertOverCapRejection(gate, threadContext, "over-cap caller should be rejected");

        gate.onReady();
        assertThat("all parked listeners should be released on ready", parked.get(), equalTo(maxPending));

        // Once the gate fires, the pending counter drains and new callers succeed immediately regardless of cap.
        AtomicBoolean postReadyCalled = new AtomicBoolean();
        gate.addListener(ActionListener.running(() -> postReadyCalled.set(true)), threadContext);
        assertThat("listener registered after ready should fire immediately", postReadyCalled.get(), equalTo(true));
    }

    public void testSearchReadyGateSlotCloseFreesPending() {
        int maxPending = 2;
        IndexShard.SearchReadyGate gate = new IndexShard.SearchReadyGate(() -> maxPending, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);

        // Fill the cap. Listeners stay parked because the gate has not fired.
        AtomicInteger fired = new AtomicInteger();
        Releasable slot1 = gate.addListener(ActionListener.running(fired::incrementAndGet), threadContext);
        gate.addListener(ActionListener.running(fired::incrementAndGet), threadContext);
        assertThat("listeners must be parked while waiting for the gate", fired.get(), equalTo(0));

        // Over-cap caller is rejected while the slots are held.
        assertOverCapRejection(gate, threadContext);

        // Closing slot1 must free a pending slot even though the gate has not fired and the parked listener
        // for slot1 has not been notified externally; this models the task-cancellation case.
        slot1.close();
        AtomicBoolean accepted = new AtomicBoolean();
        gate.addListener(ActionListener.running(() -> accepted.set(true)), threadContext);
        assertThat("freed slot must allow a new caller to park", accepted.get(), equalTo(false));

        // Closing the same handle twice must not double-decrement and let an extra caller in over the cap.
        slot1.close();
        assertOverCapRejection(gate, threadContext, "idempotent close must not free additional capacity");

        // When the gate finally fires, the runAfter hook attached to slot1's listener races with the
        // already-released flag and must not decrement pending again. We verify by filling the cap from scratch
        // after the drain and checking that the next caller is parked, not let in beyond the limit.
        gate.onReady();
        assertThat("all parked listeners (including the slot1 listener) must fire", fired.get(), equalTo(2));
    }

    public void testSearchReadyGateDynamicCap() {
        AtomicInteger cap = new AtomicInteger(2);
        IndexShard.SearchReadyGate gate = new IndexShard.SearchReadyGate(cap::get, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);

        gate.addListener(ActionListener.noop(), threadContext);
        gate.addListener(ActionListener.noop(), threadContext);

        assertOverCapRejection(gate, threadContext);

        // Raising the cap at runtime allows the next caller through without releasing the earlier parked ones.
        cap.set(3);
        AtomicBoolean accepted = new AtomicBoolean();
        gate.addListener(ActionListener.running(() -> accepted.set(true)), threadContext);
        assertThat("listener registered while cap allows should be parked, not rejected", accepted.get(), equalTo(false));
    }

    public void testDefaultMaxPendingSupplierUsesFallbackForUnboundedQueue() {
        // Anchor on what the formula yields with an explicit queue size equal to the fallback constant. Asserting
        // against this value (rather than UNBOUNDED_QUEUE_FALLBACK directly) keeps the test order-independent: the
        // formula reads the node-global recovering-shard counter, which other tests may transiently bump.
        int expected = IndexShard.SearchReadyGate.defaultMaxPendingSupplier((long) IndexShard.SearchReadyGate.UNBOUNDED_QUEUE_FALLBACK)
            .getAsInt();

        // null queue size (unbounded scaling pool): supplier must use UNBOUNDED_QUEUE_FALLBACK as a queue-size substitute.
        assertThat(IndexShard.SearchReadyGate.defaultMaxPendingSupplier((Long) null).getAsInt(), equalTo(expected));

        // Zero queue size: treated the same as unbounded.
        assertThat(IndexShard.SearchReadyGate.defaultMaxPendingSupplier(0L).getAsInt(), equalTo(expected));
    }

    /**
     * Exercises {@code onShardStateChanged} idempotency and the full RECOVERING lifecycle by observing the
     * node-global counter through {@link IndexShard.SearchReadyGate#defaultMaxPendingSupplier(Long)}: with a known
     * queue size, the supplier's output is a pure function of the recovering-shard count, so relative changes to its
     * output reflect counter changes without needing to read the counter directly.
     * <p>
     * Uses two gates so the counter crosses {@code >= 2}: the formula clamps divisor to 1, so a single
     * increment from 0 to 1 leaves the cap unchanged — only the second concurrently-recovering shard drops it.
     */
    public void testOnShardStateChangedIdempotencyAndLifecycleViaSupplier() {
        // Large queue size keeps the supplier well above the per-shard minimum across the counter range exercised here.
        IntSupplier supplier = IndexShard.SearchReadyGate.defaultMaxPendingSupplier(100_000L);
        int baseline = supplier.getAsInt();

        IndexShard.SearchReadyGate gateA = new IndexShard.SearchReadyGate(() -> Integer.MAX_VALUE, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        IndexShard.SearchReadyGate gateB = new IndexShard.SearchReadyGate(() -> Integer.MAX_VALUE, EsExecutors.DIRECT_EXECUTOR_SERVICE);

        // The test directly manipulates the node-global counter via onShardStateChanged; the finally block
        // guarantees we leave it where we found it even if an assertion fails mid-test, so we don't pollute
        // other tests sharing this JVM.
        try {
            // Counter 0 -> 1: divisor clamped to 1, supplier unchanged.
            gateA.onShardStateChanged(IndexShardState.RECOVERING);
            assertThat(supplier.getAsInt(), equalTo(baseline));
            // Idempotent: repeating RECOVERING on gateA must not increment again.
            gateA.onShardStateChanged(IndexShardState.RECOVERING);
            assertThat("repeated RECOVERING must not increment again", supplier.getAsInt(), equalTo(baseline));

            // Counter 1 -> 2 via gateB: cap must drop.
            gateB.onShardStateChanged(IndexShardState.RECOVERING);
            int withTwoRecovering = supplier.getAsInt();
            assertThat("cap should drop once a second shard is counted as recovering", withTwoRecovering, lessThan(baseline));

            // Leaving RECOVERING on gateB: counter 2 -> 1, cap returns to baseline.
            gateB.onShardStateChanged(IndexShardState.POST_RECOVERY);
            assertThat(supplier.getAsInt(), equalTo(baseline));
            // Repeating non-RECOVERING on gateB must not decrement again.
            gateB.onShardStateChanged(IndexShardState.POST_RECOVERY);
            assertThat("repeated non-RECOVERING must not decrement again", supplier.getAsInt(), equalTo(baseline));
            gateB.onShardStateChanged(IndexShardState.CLOSED);
            assertThat(supplier.getAsInt(), equalTo(baseline));
        } finally {
            // Both gates are idempotent on CLOSED, so this is safe regardless of where the try body stopped.
            gateA.onShardStateChanged(IndexShardState.CLOSED);
            gateB.onShardStateChanged(IndexShardState.CLOSED);
        }
    }

    public void testWaitForPrimaryTermAndGenerationFailsForClosedShard() throws IOException {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard initializingShard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);

        var future = new PlainActionFuture<Long>();
        initializingShard.waitForPrimaryTermAndGeneration(0L, 0L, future);

        assertFalse("waitForPrimaryTermAndGeneration should be waiting", future.isDone());
        closeShards(initializingShard);
        // Should bail out earlier without calling the engine
        assertNotNull(ExceptionsHelper.unwrap(expectThrows(Exception.class, future::get), IndexShardClosedException.class));
    }

    public void testRecoverFromLocalShard() throws IOException {
        Settings settings = indexSettings(IndexVersion.current(), 1, 1).build();
        IndexMetadata metadata = IndexMetadata.builder("source")
            .putMapping("{ \"properties\": { \"foo\":  { \"type\": \"text\"}}}")
            .settings(settings)
            .primaryTerm(0, 1)
            .build();

        IndexShard sourceShard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(sourceShard);

        indexDoc(sourceShard, "_doc", "0", "{\"foo\" : \"bar\"}");
        indexDoc(sourceShard, "_doc", "1", "{\"foo\" : \"bar\"}");
        sourceShard.refresh("test");

        ShardRouting targetRouting = shardRoutingBuilder(new ShardId("index_1", "index_1", 0), "n1", true, ShardRoutingState.INITIALIZING)
            .withRecoverySource(RecoverySource.LocalShardsRecoverySource.INSTANCE)
            .build();

        final IndexShard targetShard;
        Map<String, MappingMetadata> requestedMappingUpdates = ConcurrentCollections.newConcurrentMap();
        {
            targetShard = newShard(targetRouting, null);
            targetShard.markAsRecovering("store");

            BiConsumer<MappingMetadata, ActionListener<Void>> mappingConsumer = (mapping, listener) -> {
                assertNull(requestedMappingUpdates.put("_doc", mapping));
                listener.onResponse(null);
            };

            final IndexShard differentIndex = newShard(new ShardId("index_2", "index_2", 0), true);
            recoverShardFromStore(differentIndex);
            expectThrows(IllegalArgumentException.class, () -> {
                final PlainActionFuture<Void> future = new PlainActionFuture<>();
                targetShard.recoverFromLocalShards(mappingConsumer, Arrays.asList(sourceShard, differentIndex), future);
                future.actionGet();
            });
            closeShards(differentIndex);

            // check that an error from the mapper service is handled correctly
            final PlainActionFuture<Void> badMapperFuture = new PlainActionFuture<>();
            final IndexShard badMapper = spy(targetShard);
            doThrow(IllegalArgumentException.class).when(badMapper).mapperService();
            final BiConsumer<MappingMetadata, ActionListener<Void>> noopConsumer = (mapping, listener) -> listener.onResponse(null);
            badMapper.recoverFromLocalShards(noopConsumer, List.of(sourceShard), badMapperFuture);
            assertThrows(IndexShardRecoveryException.class, badMapperFuture::actionGet);

            final PlainActionFuture<Void> future = new PlainActionFuture<>();
            targetShard.recoverFromLocalShards(mappingConsumer, Arrays.asList(sourceShard), future);
            future.actionGet(); // Fail test on throw
            RecoveryState recoveryState = targetShard.recoveryState();
            assertEquals(RecoveryState.Stage.DONE, recoveryState.getStage());
            assertTrue(recoveryState.getIndex().fileDetails().size() > 0);
            for (RecoveryState.FileDetail file : recoveryState.getIndex().fileDetails()) {
                if (file.reused()) {
                    assertEquals(file.recovered(), 0);
                } else {
                    assertEquals(file.recovered(), file.length());
                }
            }
            // check that local checkpoint of new primary is properly tracked after recovery
            assertThat(targetShard.getLocalCheckpoint(), equalTo(1L));
            assertThat(targetShard.getReplicationTracker().getGlobalCheckpoint(), equalTo(1L));
            IndexShardTestCase.updateRoutingEntry(targetShard, ShardRoutingHelper.moveToStarted(targetShard.routingEntry()));
            assertThat(
                targetShard.getReplicationTracker()
                    .getTrackedLocalCheckpointForShard(targetShard.routingEntry().allocationId().getId())
                    .getLocalCheckpoint(),
                equalTo(1L)
            );
            assertDocCount(targetShard, 2);
        }
        // now check that it's persistent ie. that the added shards are committed
        {
            final IndexShard newShard = reinitShard(targetShard);
            recoverShardFromStore(newShard);
            assertDocCount(newShard, 2);
            closeShards(newShard);
        }

        assertThat(requestedMappingUpdates, hasKey("_doc"));
        assertThat(requestedMappingUpdates.get("_doc").source().string(), equalTo("""
            {"properties":{"foo":{"type":"text"}}}"""));

        closeShards(sourceShard, targetShard);
    }

    public void testRequestRecoveryCancellationThrowsWhenShardHasAlreadyStarted() throws IOException {
        final IndexShard shard = newStartedShard();
        expectThrows(IndexShardNotRecoveringException.class, shard::requestRecoveryCancellation);
        assertFalse(shard.isRecoveryCancellationRequested());
        shard.ensureRecoveryNotCancelled();
        closeShards(shard);
    }

    public void testRequestRecoveryCancellationSetsFlagForCreatedShard() throws Exception {
        final IndexShard shard = newShard(true);
        assertThat(shard.state(), equalTo(IndexShardState.CREATED));
        shard.requestRecoveryCancellation();
        shard.markAsRecovering("store");
        assertTrue(shard.isRecoveryCancellationRequested());
        expectThrows(RecoveryCancelledException.class, shard::ensureRecoveryNotCancelled);
        closeShards(shard);
    }

    public void testRequestRecoveryCancellationSetsFlagForStoreRecovery() throws Exception {
        final IndexShard shard = reinitShard(newStartedShard(true));
        shard.markAsRecovering("store");
        shard.requestRecoveryCancellation();
        assertTrue(shard.isRecoveryCancellationRequested());
        expectThrows(RecoveryCancelledException.class, shard::ensureRecoveryNotCancelled);
        closeShards(shard);
    }

    public void testCancellationFlagSetInCreatedStateCancelsNonPeerRecovery() throws Exception {
        final IndexShard shard = reinitShard(newStartedShard(true));
        assertThat(shard.state(), equalTo(IndexShardState.CREATED));

        shard.requestRecoveryCancellation();
        shard.markAsRecovering("store");
        assertTrue(shard.isRecoveryCancellationRequested());
        expectThrows(RecoveryCancelledException.class, shard::ensureRecoveryNotCancelled);
        closeShards(shard);
    }

    public void testRequestRecoveryCancellationSetsFlagForPeerRecovery() throws Exception {
        final IndexMetadata metadata = newTestIndexMetadata();
        final IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "node1", metadata, null);
        recoverShardFromStore(primary);
        final IndexShard replica = newShard(primary.shardId(), false, "node2", metadata, null);
        replica.markAsRecovering("peer");
        replica.requestRecoveryCancellation();
        assertTrue(replica.isRecoveryCancellationRequested());
        expectThrows(RecoveryCancelledException.class, replica::ensureRecoveryNotCancelled);
        closeShards(primary, replica);
    }

    public void testCancellationFlagSetInCreatedStateCancelsPeerRecovery() throws Exception {
        final IndexMetadata metadata = newTestIndexMetadata();
        final IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "node1", metadata, null);
        recoverShardFromStore(primary);
        final IndexShard replica = newShard(primary.shardId(), false, "node2", metadata, null);
        assertThat(replica.state(), equalTo(IndexShardState.CREATED));

        replica.requestRecoveryCancellation();
        replica.markAsRecovering("peer");
        assertTrue(replica.isRecoveryCancellationRequested());
        expectThrows(RecoveryCancelledException.class, replica::ensureRecoveryNotCancelled);

        closeShards(primary, replica);
    }

    /// The cancellation can arrive before the recovery has marked the shard as recovering. The listener is notified of every request,
    /// before and after that point.
    public void testRequestRecoveryCancellationNotifiesListenerOfEveryRequestBeforeRecoveryStarts() throws Exception {
        final var notifications = new AtomicInteger();
        final var notificationsSeeingCancellation = new AtomicInteger();
        final var shard = newPrimaryShardWithEventListener(new IndexEventListener() {
            @Override
            public void onRecoveryCancellationRequested(IndexShard indexShard) {
                notifications.incrementAndGet();
                if (indexShard.isRecoveryCancellationRequested()) {
                    notificationsSeeingCancellation.incrementAndGet();
                }
            }
        });
        assertThat(shard.state(), equalTo(IndexShardState.CREATED));

        shard.requestRecoveryCancellation();
        shard.requestRecoveryCancellation();
        shard.markAsRecovering("store");
        shard.requestRecoveryCancellation();

        assertThat(notifications.get(), equalTo(3));
        assertThat(notificationsSeeingCancellation.get(), equalTo(3));
        closeShards(shard);
    }

    /// The cancellation arrives while the shard is recovering. The listener is notified of every request.
    public void testRequestRecoveryCancellationNotifiesListenerOfEveryRequestWhileRecovering() throws Exception {
        final var notifications = new AtomicInteger();
        final var notificationsSeeingCancellation = new AtomicInteger();
        final var shard = newPrimaryShardWithEventListener(new IndexEventListener() {
            @Override
            public void onRecoveryCancellationRequested(IndexShard indexShard) {
                notifications.incrementAndGet();
                if (indexShard.isRecoveryCancellationRequested()) {
                    notificationsSeeingCancellation.incrementAndGet();
                }
            }
        });
        shard.markAsRecovering("store");
        assertThat(shard.state(), equalTo(IndexShardState.RECOVERING));

        shard.requestRecoveryCancellation();
        shard.requestRecoveryCancellation();

        assertThat(notifications.get(), equalTo(2));
        assertThat(notificationsSeeingCancellation.get(), equalTo(2));
        closeShards(shard);
    }

    /// A cancellation request for a shard that is already past recovery is rejected, so nobody is told about a cancellation that did not
    /// happen.
    public void testRequestRecoveryCancellationDoesNotNotifyListenerWhenShardHasAlreadyStarted() throws Exception {
        final var notifications = new AtomicInteger();
        final var shard = newPrimaryShardWithEventListener(new IndexEventListener() {
            @Override
            public void onRecoveryCancellationRequested(IndexShard indexShard) {
                notifications.incrementAndGet();
            }
        });
        recoverShardFromStore(shard);
        assertThat(shard.state(), equalTo(IndexShardState.STARTED));

        expectThrows(IndexShardNotRecoveringException.class, shard::requestRecoveryCancellation);

        assertThat(notifications.get(), equalTo(0));
        assertThat(shard.isRecoveryCancellationRequested(), is(false));
        closeShards(shard);
    }

    /// Creates a primary shard that will recover from an empty store, notifying the given listener of shard events.
    private IndexShard newPrimaryShardWithEventListener(IndexEventListener indexEventListener) throws IOException {
        final var shardId = new ShardId("index", "_na_", 0);
        final var shardRouting = shardRoutingBuilder(shardId, "node", true, ShardRoutingState.INITIALIZING).withRecoverySource(
            RecoverySource.EmptyStoreRecoverySource.INSTANCE
        ).build();
        final var dataPath = new NodeEnvironment.DataPath(createTempDir());
        final var shardPath = new ShardPath(false, dataPath.resolve(shardId), dataPath.resolve(shardId), shardId);
        final var metadata = IndexMetadata.builder(shardRouting.getIndexName())
            .settings(indexSettings(IndexVersion.current(), 1, 0).build())
            .primaryTerm(0, 1)
            .build();
        return newShard(
            shardRouting,
            null,
            shardPath,
            metadata,
            null,
            null,
            new InternalEngineFactory(),
            NOOP_GCP_SYNCER,
            RetentionLeaseSyncer.EMPTY,
            indexEventListener
        );
    }

    public void testPreRecoveryThrowsIndexShardClosedException() throws IOException {
        IndexShard shard = newShard(true);
        shard.markAsRecovering("for testing");
        closeShards(shard);
        expectThrows(IndexShardClosedException.class, () -> shard.preRecovery(ActionListener.noop()));
    }

    public void testPrepareForIndexRecoveryThrowsIndexShardClosedException() throws IOException {
        IndexShard shard = newShard(true);
        shard.markAsRecovering("for testing");
        closeShards(shard);
        expectThrows(IndexShardClosedException.class, shard::prepareForIndexRecovery);
    }

    public void testRecoverLocallyUpToGlobalCheckpointFailsWithIndexShardClosedException() throws IOException {
        IndexShard shard = newShard(true);
        shard.markAsRecovering("for testing");
        closeShards(shard);
        PlainActionFuture<Long> future = new PlainActionFuture<>();
        shard.recoverLocallyUpToGlobalCheckpoint(future);
        expectThrows(IndexShardClosedException.class, future::actionGet);
    }

    public void testOpenEngineAndRecoverFromTranslogThrowsIndexShardClosedException() throws IOException {
        IndexShard shard = newStartedShard(true);
        shard = reinitShard(shard);
        shard.markAsRecovering("for testing");
        shard.prepareForIndexRecovery();
        shard.recoveryState().getIndex().setFileDetailsComplete();
        closeShardNoCheck(shard);
        try {
            final PlainActionFuture<Void> future = new PlainActionFuture<>();
            shard.openEngineAndRecoverFromTranslog(future);
            expectThrows(IndexShardClosedException.class, future::actionGet);
        } finally {
            IOUtils.close(shard.store());
        }
    }

    public void testResetRecoveryStageThrowsIndexShardClosedException() throws IOException {
        final IndexMetadata metadata = newTestIndexMetadata();
        final IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "node1", metadata, null);
        recoverShardFromStore(primary);
        final IndexShard replica = newShard(primary.shardId(), false, "node2", metadata, null);
        replica.markAsRecovering("peer");
        closeShards(primary, replica);
        expectThrows(IndexShardClosedException.class, replica::resetRecoveryStage);
    }

    public void testCompletionStatsMarksSearcherAccessed() throws Exception {
        IndexShard indexShard = null;
        try {
            indexShard = newStartedShard();
            IndexShard shard = indexShard;
            assertBusy(() -> {
                ThreadPool threadPool = shard.getThreadPool();
                assertThat(threadPool.relativeTimeInMillis(), greaterThan(shard.getLastSearcherAccess()));
            });
            long prevAccessTime = shard.getLastSearcherAccess();
            indexShard.completionStats();
            assertThat("searcher was marked as accessed", shard.getLastSearcherAccess(), equalTo(prevAccessTime));
        } finally {
            closeShards(indexShard);
        }
    }

    public void testDocStats() throws Exception {
        IndexShard indexShard = null;
        try {
            indexShard = newStartedShard(
                false,
                Settings.builder().put(IndexSettings.INDEX_SOFT_DELETES_RETENTION_OPERATIONS_SETTING.getKey(), 0).build()
            );
            final long numDocs = randomIntBetween(2, 32); // at least two documents so we have docs to delete
            final long numDocsToDelete = randomLongBetween(1, numDocs);
            for (int i = 0; i < numDocs; i++) {
                final String id = Integer.toString(i);
                indexDoc(indexShard, "_doc", id);
            }
            if (randomBoolean()) {
                indexShard.refresh("test");
            } else {
                indexShard.flush(new FlushRequest());
            }
            {
                IndexShard shard = indexShard;
                assertBusy(() -> {
                    ThreadPool threadPool = shard.getThreadPool();
                    assertThat(threadPool.relativeTimeInMillis(), greaterThan(shard.getLastSearcherAccess()));
                });
                long prevAccessTime = shard.getLastSearcherAccess();
                final DocsStats docsStats = indexShard.docStats();
                assertThat("searcher was marked as accessed", shard.getLastSearcherAccess(), equalTo(prevAccessTime));
                assertThat(docsStats.getCount(), equalTo(numDocs));
                try (Engine.Searcher searcher = indexShard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                    assertTrue(searcher.getIndexReader().numDocs() <= docsStats.getCount());
                }
                assertThat(docsStats.getDeleted(), equalTo(0L));
                assertThat(docsStats.getTotalSizeInBytes(), greaterThan(0L));
            }

            final List<Integer> ids = randomSubsetOf(
                Math.toIntExact(numDocsToDelete),
                IntStream.range(0, Math.toIntExact(numDocs)).boxed().toList()
            );
            for (final Integer i : ids) {
                final String id = Integer.toString(i);
                deleteDoc(indexShard, id);
                indexDoc(indexShard, "_doc", id);
            }
            // Need to update and sync the global checkpoint and the retention leases for the soft-deletes retention MergePolicy.
            final long newGlobalCheckpoint = indexShard.getLocalCheckpoint();
            if (indexShard.routingEntry().primary()) {
                indexShard.updateLocalCheckpointForShard(indexShard.routingEntry().allocationId().getId(), indexShard.getLocalCheckpoint());
                indexShard.updateGlobalCheckpointForShard(
                    indexShard.routingEntry().allocationId().getId(),
                    indexShard.getLocalCheckpoint()
                );
                indexShard.syncRetentionLeases();
            } else {
                indexShard.updateGlobalCheckpointOnReplica(newGlobalCheckpoint, "test");

                final RetentionLeases retentionLeases = indexShard.getRetentionLeases();
                indexShard.updateRetentionLeasesOnReplica(
                    new RetentionLeases(
                        retentionLeases.primaryTerm(),
                        retentionLeases.version() + 1,
                        retentionLeases.leases()
                            .stream()
                            .map(
                                lease -> new RetentionLease(
                                    lease.id(),
                                    newGlobalCheckpoint + 1,
                                    lease.timestamp(),
                                    ReplicationTracker.PEER_RECOVERY_RETENTION_LEASE_SOURCE
                                )
                            )
                            .toList()
                    )
                );
            }
            indexShard.sync();
            // flush the buffered deletes
            final FlushRequest flushRequest = new FlushRequest();
            flushRequest.force(false);
            flushRequest.waitIfOngoing(false);
            indexShard.flush(flushRequest);

            if (randomBoolean()) {
                indexShard.refresh("test");
            }
            {
                final DocsStats docStats = indexShard.docStats();
                try (Engine.Searcher searcher = indexShard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                    assertTrue(searcher.getIndexReader().numDocs() <= docStats.getCount());
                }
                assertThat(docStats.getCount(), equalTo(numDocs));
            }

            // merge them away
            final ForceMergeRequest forceMergeRequest = new ForceMergeRequest();
            forceMergeRequest.maxNumSegments(1);
            indexShard.forceMerge(forceMergeRequest);

            if (randomBoolean()) {
                indexShard.refresh("test");
            } else {
                indexShard.flush(new FlushRequest());
            }
            {
                final DocsStats docStats = indexShard.docStats();
                assertThat(docStats.getCount(), equalTo(numDocs));
                assertThat(docStats.getDeleted(), equalTo(0L));
                assertThat(docStats.getTotalSizeInBytes(), greaterThan(0L));
            }
        } finally {
            closeShards(indexShard);
        }
    }

    public void testEstimateTotalDocSize() throws Exception {
        IndexShard indexShard = null;
        try {
            indexShard = newStartedShard(true);

            int numDoc = randomIntBetween(100, 200);
            for (int i = 0; i < numDoc; i++) {
                String doc = Strings.toString(
                    XContentFactory.jsonBuilder()
                        .startObject()
                        .field("count", randomInt())
                        .field("point", randomFloat())
                        .field("description", randomUnicodeOfCodepointLength(100))
                        .endObject()
                );
                indexDoc(indexShard, "_doc", Integer.toString(i), doc);
            }

            assertThat("Without flushing, segment sizes should be zero", indexShard.docStats().getTotalSizeInBytes(), equalTo(0L));

            if (randomBoolean()) {
                indexShard.flush(new FlushRequest());
            } else {
                indexShard.refresh("test");
            }
            {
                final DocsStats docsStats = indexShard.docStats();
                final StoreStats storeStats = indexShard.storeStats();
                assertThat(storeStats.sizeInBytes(), greaterThan(numDoc * 100L)); // A doc should be more than 100 bytes.

                assertThat(
                    "Estimated total document size is too small compared with the stored size",
                    docsStats.getTotalSizeInBytes(),
                    greaterThanOrEqualTo(storeStats.sizeInBytes() * 80 / 100)
                );
                assertThat(
                    "Estimated total document size is too large compared with the stored size",
                    docsStats.getTotalSizeInBytes(),
                    lessThanOrEqualTo(storeStats.sizeInBytes() * 120 / 100)
                );
            }

            // Do some updates and deletes, then recheck the correlation again.
            for (int i = 0; i < numDoc / 2; i++) {
                if (randomBoolean()) {
                    deleteDoc(indexShard, Integer.toString(i));
                } else {
                    indexDoc(indexShard, "_doc", Integer.toString(i), "{\"foo\": \"bar\"}");
                }
            }
            if (randomBoolean()) {
                indexShard.flush(new FlushRequest());
            } else {
                indexShard.refresh("test");
            }
            {
                final DocsStats docsStats = indexShard.docStats();
                final StoreStats storeStats = indexShard.storeStats();
                assertThat(
                    "Estimated total document size is too small compared with the stored size",
                    docsStats.getTotalSizeInBytes(),
                    greaterThanOrEqualTo(storeStats.sizeInBytes() * 80 / 100)
                );
                assertThat(
                    "Estimated total document size is too large compared with the stored size",
                    docsStats.getTotalSizeInBytes(),
                    lessThanOrEqualTo(storeStats.sizeInBytes() * 120 / 100)
                );
            }

        } finally {
            closeShards(indexShard);
        }
    }

    /**
     * here we are simulating the scenario that happens when we do async shard fetching from GatewaySerivce while we are finishing
     * a recovery and concurrently clean files. This should always be possible without any exception. Yet there was a bug where IndexShard
     * acquired the index writer lock before it called into the store that has it's own locking for metadata reads
     */
    public void testReadSnapshotConcurrently() throws IOException, InterruptedException {
        IndexShard indexShard = newStartedShard();
        indexDoc(indexShard, "_doc", "0", "{}");
        if (randomBoolean()) {
            indexShard.refresh("test");
        }
        indexDoc(indexShard, "_doc", "1", "{}");
        indexShard.flush(new FlushRequest());
        closeShards(indexShard);

        final IndexShard newShard = reinitShard(indexShard);
        Store.MetadataSnapshot storeFileMetadatas = newShard.snapshotStoreMetadata();
        assertTrue("at least 2 files, commit and data: " + storeFileMetadatas.toString(), storeFileMetadatas.size() > 1);
        AtomicBoolean stop = new AtomicBoolean(false);
        CountDownLatch latch = new CountDownLatch(1);
        expectThrows(AlreadyClosedException.class, () -> newShard.getEngine()); // no engine
        Thread thread = new Thread(() -> {
            latch.countDown();
            while (stop.get() == false) {
                try {
                    Store.MetadataSnapshot readMeta = newShard.snapshotStoreMetadata();
                    assertEquals(0, storeFileMetadatas.recoveryDiff(readMeta).different.size());
                    assertEquals(0, storeFileMetadatas.recoveryDiff(readMeta).missing.size());
                    assertEquals(storeFileMetadatas.size(), storeFileMetadatas.recoveryDiff(readMeta).identical.size());
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            }
        });
        thread.start();
        latch.await();

        int iters = iterations(10, 100);
        for (int i = 0; i < iters; i++) {
            newShard.store().cleanupAndVerify("test", storeFileMetadatas);
        }
        assertTrue(stop.compareAndSet(false, true));
        thread.join();
        closeShards(newShard);
    }

    public void testIndexCheckOnStartup() throws Exception {
        final IndexShard indexShard = newStartedShard(true);

        final long numDocs = between(10, 100);
        for (long i = 0; i < numDocs; i++) {
            indexDoc(indexShard, "_doc", Long.toString(i), "{}");
        }
        indexShard.flush(new FlushRequest());
        closeShards(indexShard);

        final ShardPath shardPath = indexShard.shardPath();

        final Path indexPath = shardPath.getDataPath().resolve(ShardPath.INDEX_FOLDER_NAME);
        CorruptionUtils.corruptIndex(random(), indexPath, false);

        final AtomicInteger corruptedMarkerCount = new AtomicInteger();
        final SimpleFileVisitor<Path> corruptedVisitor = new SimpleFileVisitor<Path>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                if (Files.isRegularFile(file) && file.getFileName().toString().startsWith(Store.CORRUPTED_MARKER_NAME_PREFIX)) {
                    corruptedMarkerCount.incrementAndGet();
                }
                return FileVisitResult.CONTINUE;
            }
        };
        Files.walkFileTree(indexPath, corruptedVisitor);

        assertThat("corruption marker should not be there", corruptedMarkerCount.get(), equalTo(0));

        final ShardRouting shardRouting = ShardRoutingHelper.initWithSameId(
            indexShard.routingEntry(),
            RecoverySource.ExistingStoreRecoverySource.INSTANCE
        );
        // start shard and perform index check on startup. It enforce shard to fail due to corrupted index files
        final IndexMetadata indexMetadata = IndexMetadata.builder(indexShard.indexSettings().getIndexMetadata())
            .settings(
                Settings.builder()
                    .put(indexShard.indexSettings.getSettings())
                    .put(IndexSettings.INDEX_CHECK_ON_STARTUP.getKey(), randomFrom("true", "checksum"))
            )
            .build();

        IndexShard corruptedShard = newShard(
            shardRouting,
            null,
            shardPath,
            indexMetadata,
            null,
            null,
            indexShard.engineFactory,
            indexShard.getGlobalCheckpointSyncer(),
            indexShard.getRetentionLeaseSyncer(),
            IndexEventListener.NOOP
        );

        try (var mockLog = MockLog.capture(IndexShard.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "expensive checks warning",
                    "org.elasticsearch.index.shard.IndexShard",
                    Level.WARN,
                    "performing expensive diagnostic checks during shard startup [index.shard.check_on_startup=*]; these checks "
                        + "should only be enabled temporarily, you must remove this index setting as soon as possible"
                )
            );

            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "failure message",
                    "org.elasticsearch.index.shard.IndexShard",
                    Level.WARN,
                    "check index [failure]*"
                )
            );

            final IndexShardRecoveryException indexShardRecoveryException = expectThrows(
                IndexShardRecoveryException.class,
                () -> newStartedShard(p -> corruptedShard, true)
            );
            assertThat(indexShardRecoveryException.getMessage(), equalTo("failed to recover from gateway"));
            assertThat(
                asInstanceOf(RecoveryFailedException.class, indexShardRecoveryException.getCause()).getMessage(),
                containsString("Recovery failed")
            );

            mockLog.assertAllExpectationsMatched();
        }

        // check that corrupt marker is there
        Files.walkFileTree(indexPath, corruptedVisitor);
        assertThat("store has to be marked as corrupted", corruptedMarkerCount.get(), equalTo(1));

        // Close the directory under the shard first because it's probably a MockDirectoryWrapper which throws exceptions when corrupt
        try {
            ((FilterDirectory) corruptedShard.store().directory()).getDelegate().close();
        } catch (CorruptIndexException | IndexFormatTooNewException | IndexFormatTooOldException | RuntimeException e) {
            // ignored
        }

        closeShards(corruptedShard);
    }

    public void testShardDoesNotStartIfCorruptedMarkerIsPresent() throws Exception {
        final IndexShard indexShard = newStartedShard(true);

        final long numDocs = between(10, 100);
        for (long i = 0; i < numDocs; i++) {
            indexDoc(indexShard, "_doc", Long.toString(i), "{}");
        }
        indexShard.flush(new FlushRequest());
        closeShards(indexShard);

        final ShardPath shardPath = indexShard.shardPath();

        final ShardRouting shardRouting = ShardRoutingHelper.initWithSameId(
            indexShard.routingEntry(),
            RecoverySource.ExistingStoreRecoverySource.INSTANCE
        );
        final IndexMetadata indexMetadata = indexShard.indexSettings().getIndexMetadata();

        final Path indexPath = shardPath.getDataPath().resolve(ShardPath.INDEX_FOLDER_NAME);

        // create corrupted marker
        final String corruptionMessage = "fake ioexception";
        try (Store store = createStore(indexShard.indexSettings(), shardPath)) {
            store.markStoreCorrupted(new IOException(corruptionMessage));
        }

        // try to start shard on corrupted files
        final IndexShard corruptedShard = newShard(
            shardRouting,
            null,
            shardPath,
            indexMetadata,
            null,
            null,
            indexShard.engineFactory,
            indexShard.getGlobalCheckpointSyncer(),
            indexShard.getRetentionLeaseSyncer(),
            IndexEventListener.NOOP
        );

        final IndexShardRecoveryException exception1 = expectThrows(
            IndexShardRecoveryException.class,
            () -> newStartedShard(p -> corruptedShard, true)
        );
        assertThat(exception1.getCause().getMessage(), equalTo(corruptionMessage + " (resource=preexisting_corruption)"));
        closeShards(corruptedShard);

        final AtomicInteger corruptedMarkerCount = new AtomicInteger();
        final SimpleFileVisitor<Path> corruptedVisitor = new SimpleFileVisitor<Path>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                if (Files.isRegularFile(file) && file.getFileName().toString().startsWith(Store.CORRUPTED_MARKER_NAME_PREFIX)) {
                    corruptedMarkerCount.incrementAndGet();
                }
                return FileVisitResult.CONTINUE;
            }
        };
        Files.walkFileTree(indexPath, corruptedVisitor);
        assertThat("store has to be marked as corrupted", corruptedMarkerCount.get(), equalTo(1));

        // try to start another time shard on corrupted files
        final IndexShard corruptedShard2 = newShard(
            shardRouting,
            null,
            shardPath,
            indexMetadata,
            null,
            null,
            indexShard.engineFactory,
            indexShard.getGlobalCheckpointSyncer(),
            indexShard.getRetentionLeaseSyncer(),
            IndexEventListener.NOOP
        );

        final IndexShardRecoveryException exception2 = expectThrows(
            IndexShardRecoveryException.class,
            () -> newStartedShard(p -> corruptedShard2, true)
        );
        assertThat(exception2.getCause().getMessage(), equalTo(corruptionMessage + " (resource=preexisting_corruption)"));
        closeShards(corruptedShard2);

        // check that corrupt marker is there
        corruptedMarkerCount.set(0);
        Files.walkFileTree(indexPath, corruptedVisitor);
        assertThat("store still has a single corrupt marker", corruptedMarkerCount.get(), equalTo(1));
    }

    /**
     * Simulates a scenario that happens when we are async fetching snapshot metadata from GatewayService
     * and checking index concurrently. This should always be possible without any exception.
     */
    public void testReadSnapshotAndCheckIndexConcurrently() throws Exception {
        final boolean isPrimary = randomBoolean();
        IndexShard indexShard = newStartedShard(isPrimary);
        final long numDocs = between(10, 100);
        for (long i = 0; i < numDocs; i++) {
            indexDoc(indexShard, "_doc", Long.toString(i), "{}");
            if (randomBoolean()) {
                indexShard.refresh("test");
            }
        }
        indexShard.flush(new FlushRequest());
        closeShards(indexShard);

        final ShardRouting shardRouting = ShardRoutingHelper.initWithSameId(
            indexShard.routingEntry(),
            isPrimary ? RecoverySource.ExistingStoreRecoverySource.INSTANCE : RecoverySource.PeerRecoverySource.INSTANCE
        );
        final IndexMetadata indexMetadata = IndexMetadata.builder(indexShard.indexSettings().getIndexMetadata())
            .settings(
                Settings.builder()
                    .put(indexShard.indexSettings.getSettings())
                    .put(IndexSettings.INDEX_CHECK_ON_STARTUP.getKey(), randomFrom("false", "true", "checksum"))
            )
            .build();
        final IndexShard newShard = newShard(
            shardRouting,
            isPrimary ? null : DiscoveryNodeUtils.builder("fake-source-node").build(),
            indexShard.shardPath(),
            indexMetadata,
            null,
            null,
            indexShard.engineFactory,
            indexShard.getGlobalCheckpointSyncer(),
            indexShard.getRetentionLeaseSyncer(),
            IndexEventListener.NOOP
        );

        Store.MetadataSnapshot storeFileMetadatas = newShard.snapshotStoreMetadata();
        assertTrue("at least 2 files, commit and data: " + storeFileMetadatas.toString(), storeFileMetadatas.size() > 1);
        AtomicBoolean stop = new AtomicBoolean(false);
        CountDownLatch latch = new CountDownLatch(1);
        Thread snapshotter = new Thread(() -> {
            latch.countDown();
            while (stop.get() == false) {
                try {
                    Store.MetadataSnapshot readMeta = newShard.snapshotStoreMetadata();
                    assertThat(readMeta.numDocs(), equalTo(numDocs));
                    assertThat(storeFileMetadatas.recoveryDiff(readMeta).different.size(), equalTo(0));
                    assertThat(storeFileMetadatas.recoveryDiff(readMeta).missing.size(), equalTo(0));
                    assertThat(storeFileMetadatas.recoveryDiff(readMeta).identical.size(), equalTo(storeFileMetadatas.size()));
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            }
        });
        snapshotter.start();

        if (isPrimary) {
            newShard.markAsRecovering("store");
        } else {
            newShard.markAsRecovering("peer");
        }
        int iters = iterations(10, 100);
        latch.await();
        for (int i = 0; i < iters; i++) {
            newShard.checkIndex();
        }
        assertTrue(stop.compareAndSet(false, true));
        snapshotter.join();
        closeShards(newShard);
    }

    class Result {
        private final int localCheckpoint;
        private final int maxSeqNo;

        Result(final int localCheckpoint, final int maxSeqNo) {
            this.localCheckpoint = localCheckpoint;
            this.maxSeqNo = maxSeqNo;
        }
    }

    /**
     * Index on the specified shard while introducing sequence number gaps.
     *
     * @param indexShard the shard
     * @param operations the number of operations
     * @param offset     the starting sequence number
     * @return a pair of the maximum sequence number and whether or not a gap was introduced
     * @throws IOException if an I/O exception occurs while indexing on the shard
     */
    private Result indexOnReplicaWithGaps(final IndexShard indexShard, final int operations, final int offset) throws IOException {
        int localCheckpoint = offset;
        int max = offset;
        boolean gap = false;
        Set<String> ids = new HashSet<>();
        for (int i = offset + 1; i < operations; i++) {
            if (rarely() == false || i == operations - 1) { // last operation can't be a gap as it's not a gap anymore
                final String id = ids.isEmpty() || randomBoolean() ? Integer.toString(i) : randomFrom(ids);
                if (ids.add(id) == false) { // this is an update
                    indexShard.advanceMaxSeqNoOfUpdatesOrDeletes(i);
                }
                SourceToParse sourceToParse = new SourceToParse(id, new BytesArray("{}"), XContentType.JSON);
                indexShard.applyIndexOperationOnReplica(
                    i,
                    indexShard.getOperationPrimaryTerm(),
                    1,
                    IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
                    false,
                    sourceToParse
                );
                if (gap == false && i == localCheckpoint + 1) {
                    localCheckpoint++;
                }
                max = i;
            } else {
                gap = true;
            }
            if (rarely()) {
                indexShard.flush(new FlushRequest());
            }
        }
        indexShard.sync(); // advance local checkpoint
        assert localCheckpoint == indexShard.getLocalCheckpoint();
        assert gap == false || (localCheckpoint != max);
        return new Result(localCheckpoint, max);
    }

    public void testIsSearchIdle() throws Exception {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        Settings settings = metadata.getSettings();
        recoverShardFromStore(primary);
        indexDoc(primary, "_doc", "0", "{\"foo\" : \"bar\"}");
        assertTrue(primary.getEngine().refreshNeeded());
        PlainActionFuture<Boolean> future = new PlainActionFuture<>();
        primary.scheduledRefresh(future);
        assertTrue(future.actionGet());
        assertFalse(primary.isSearchIdle());

        IndexScopedSettings scopedSettings = primary.indexSettings().getScopedSettings();
        settings = Settings.builder().put(settings).put(IndexSettings.INDEX_SEARCH_IDLE_AFTER.getKey(), TimeValue.ZERO).build();
        scopedSettings.applySettings(settings);
        assertTrue(primary.isSearchIdle());

        settings = Settings.builder()
            .put(settings)
            .put(IndexSettings.INDEX_SEARCH_IDLE_AFTER.getKey(), TimeValue.timeValueMinutes(1))
            .build();
        scopedSettings.applySettings(settings);
        assertFalse(primary.isSearchIdle());

        TimeValue tenMillis = TimeValue.timeValueMillis(10);
        settings = Settings.builder().put(settings).put(IndexSettings.INDEX_SEARCH_IDLE_AFTER.getKey(), tenMillis).build();
        scopedSettings.applySettings(settings);

        assertBusy(() -> assertTrue(primary.isSearchIdle()));
        do {
            // now loop until we are fast enough... shouldn't take long
            primary.ensureShardSearchActive(aBoolean -> {});
            if (primary.isSearchIdle()) {
                assertTrue(primary.searchIdleTime() >= tenMillis.millis());
            }
        } while (primary.isSearchIdle());

        assertBusy(() -> assertTrue(primary.isSearchIdle()));
        do {
            // now loop until we are fast enough... shouldn't take long
            primary.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT).close();
            if (primary.isSearchIdle()) {
                assertTrue(primary.searchIdleTime() >= tenMillis.millis());
            }
        } while (primary.isSearchIdle());
        closeShards(primary);
    }

    public void testScheduledRefresh() throws Exception {
        // Setup and make shard search idle:
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        Settings settings = metadata.getSettings();
        recoverShardFromStore(primary);
        indexDoc(primary, "_doc", "0", "{\"foo\" : \"bar\"}");
        assertTrue(primary.getEngine().refreshNeeded());
        PlainActionFuture<Boolean> future = new PlainActionFuture<>();
        primary.scheduledRefresh(future);
        assertTrue(future.actionGet());
        IndexScopedSettings scopedSettings = primary.indexSettings().getScopedSettings();
        settings = Settings.builder().put(settings).put(IndexSettings.INDEX_SEARCH_IDLE_AFTER.getKey(), TimeValue.ZERO).build();
        scopedSettings.applySettings(settings);

        // Index document and ensure refresh is needed but not performed:
        assertFalse(primary.getEngine().refreshNeeded());
        indexDoc(primary, "_doc", "1", "{\"foo\" : \"bar\"}");
        assertTrue(primary.getEngine().refreshNeeded());
        long lastSearchAccess = primary.getLastSearcherAccess();
        // Now since shard is search idle scheduleRefresh(...) shouldn't refresh even if a refresh is needed:
        PlainActionFuture<Boolean> future2 = new PlainActionFuture<>();
        primary.scheduledRefresh(future2);
        assertFalse(future2.actionGet());
        assertEquals(lastSearchAccess, primary.getLastSearcherAccess());
        // wait until the thread-pool has moved the timestamp otherwise we can't assert on this below
        assertBusy(() -> assertThat(primary.getThreadPool().relativeTimeInMillis(), greaterThan(lastSearchAccess)));

        // Make shard search active again and ensure previously index document is visible:
        long refreshesBefore = primary.refreshStats().getTotal();
        primary.ensureShardSearchActive(registered -> { assertTrue(registered); });
        assertBusy(() -> {
            assertFalse(primary.hasRefreshPending());
            assertThat(primary.refreshStats().getTotal(), equalTo(refreshesBefore + 1));
        });
        assertNotEquals(
            "awaitShardSearchActive must access a searcher to remove search idle state",
            lastSearchAccess,
            primary.getLastSearcherAccess()
        );
        assertTrue(lastSearchAccess < primary.getLastSearcherAccess());
        try (Engine.Searcher searcher = primary.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            assertEquals(2, searcher.getIndexReader().numDocs());
        }

        // No documents were added and shard is search active so ensureShardSearchActive(...) should behave like a noop:
        assertFalse(primary.getEngine().refreshNeeded());
        CountDownLatch latch = new CountDownLatch(1);
        primary.ensureShardSearchActive(registered -> {
            assertFalse(registered);
            try (Engine.Searcher searcher = primary.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                assertEquals(2, searcher.getIndexReader().numDocs());
            } finally {
                latch.countDown();
            }

        });
        latch.await();

        // Index a document while shard is search is idle and ensure scheduleRefresh(...) returns false:
        logger.info("--> index doc while shard search is idle");
        indexDoc(primary, "_doc", "2", "{\"foo\" : \"bar\"}");
        logger.info("--> scheduledRefresh(future4)");
        PlainActionFuture<Boolean> future4 = new PlainActionFuture<>();
        primary.scheduledRefresh(future4);
        assertFalse(future4.actionGet());

        logger.info("--> ensure search idle");
        assertTrue(primary.isSearchIdle());
        assertTrue(primary.searchIdleTime() >= TimeValue.ZERO.millis());
        long periodicFlushesBefore = primary.flushStats().getPeriodic();
        primary.flushOnIdle(0);
        assertBusy(() -> assertThat(primary.flushStats().getPeriodic(), greaterThan(periodicFlushesBefore)));

        long externalRefreshesBefore = primary.refreshStats().getExternalTotal();
        logger.info("--> scheduledRefresh(future5)");
        primary.scheduledRefresh(ActionListener.noop());
        assertBusy(() -> assertThat(primary.refreshStats().getExternalTotal(), equalTo(externalRefreshesBefore + 1)));
        try (Engine.Searcher searcher = primary.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            assertEquals(3, searcher.getIndexReader().numDocs());
        }
        closeShards(primary);
    }

    public void testEnsureShardSearchActiveDispatchesListenerOffRefreshThread() throws Exception {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(primary);
        indexDoc(primary, "_doc", "0", "{\"foo\" : \"bar\"}");
        PlainActionFuture<Boolean> refreshed = new PlainActionFuture<>();
        primary.scheduledRefresh(refreshed);
        assertTrue(refreshed.actionGet());

        Settings searchIdleSettings = Settings.builder()
            .put(primary.indexSettings().getSettings())
            .put(IndexSettings.INDEX_SEARCH_IDLE_AFTER.getKey(), TimeValue.ZERO)
            .build();
        primary.indexSettings().getScopedSettings().applySettings(searchIdleSettings);
        indexDoc(primary, "_doc", "1", "{\"foo\" : \"bar\"}");
        PlainActionFuture<Boolean> deferred = new PlainActionFuture<>();
        primary.scheduledRefresh(deferred);
        assertFalse(deferred.actionGet());
        assertTrue("a refresh should be pending while the shard is search idle", primary.hasRefreshPending());

        final String executorName = "ensure-search-active-test";
        final ExecutorService responseExecutor = Executors.newSingleThreadExecutor(
            EsExecutors.daemonThreadFactory("test-node", executorName)
        );
        try {
            final AtomicReference<String> listenerThreadName = new AtomicReference<>();
            final AtomicBoolean registered = new AtomicBoolean();
            final CountDownLatch latch = new CountDownLatch(1);
            primary.ensureShardSearchActive(responseExecutor, wasRegistered -> {
                registered.set(wasRegistered);
                listenerThreadName.set(Thread.currentThread().getName());
                latch.countDown();
            });
            safeAwait(latch);
            assertTrue("a refresh was pending so the listener must have been registered as a refresh listener", registered.get());
            assertThat(
                "listener must be dispatched to the provided executor",
                listenerThreadName.get(),
                containsString("[" + executorName + "]")
            );
            assertThat(
                "listener must not run on a refresh thread",
                listenerThreadName.get(),
                not(containsString("[" + ThreadPool.Names.REFRESH + "]"))
            );
        } finally {
            ThreadPool.terminate(responseExecutor, 10, TimeUnit.SECONDS);
        }
        closeShards(primary);
    }

    public void testEnsureShardSearchActiveRunsInlineWhenNoRefreshPending() throws Exception {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(primary);
        indexDoc(primary, "_doc", "0", "{\"foo\" : \"bar\"}");
        PlainActionFuture<Boolean> refreshed = new PlainActionFuture<>();
        primary.scheduledRefresh(refreshed);
        assertTrue(refreshed.actionGet());
        assertFalse(primary.hasRefreshPending());

        final ExecutorService responseExecutor = Executors.newSingleThreadExecutor(
            EsExecutors.daemonThreadFactory("test-node", "ensure-search-active-test")
        );
        try {
            final String callingThreadName = Thread.currentThread().getName();
            final AtomicReference<String> listenerThreadName = new AtomicReference<>();
            final AtomicBoolean registered = new AtomicBoolean(true);
            primary.ensureShardSearchActive(responseExecutor, wasRegistered -> {
                registered.set(wasRegistered);
                listenerThreadName.set(Thread.currentThread().getName());
            });
            assertFalse("no refresh was pending so the listener must not have been registered", registered.get());
            assertEquals("listener must run inline on the calling thread", callingThreadName, listenerThreadName.get());
        } finally {
            ThreadPool.terminate(responseExecutor, 10, TimeUnit.SECONDS);
        }
        closeShards(primary);
    }

    public void testEnsureShardSearchActiveRunsInlineWhenDispatchRejected() throws Exception {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(primary);
        indexDoc(primary, "_doc", "0", "{\"foo\" : \"bar\"}");
        PlainActionFuture<Boolean> refreshed = new PlainActionFuture<>();
        primary.scheduledRefresh(refreshed);
        assertTrue(refreshed.actionGet());

        Settings searchIdleSettings = Settings.builder()
            .put(primary.indexSettings().getSettings())
            .put(IndexSettings.INDEX_SEARCH_IDLE_AFTER.getKey(), TimeValue.ZERO)
            .build();
        primary.indexSettings().getScopedSettings().applySettings(searchIdleSettings);
        indexDoc(primary, "_doc", "1", "{\"foo\" : \"bar\"}");
        PlainActionFuture<Boolean> deferred = new PlainActionFuture<>();
        primary.scheduledRefresh(deferred);
        assertFalse(deferred.actionGet());
        assertTrue("a refresh should be pending while the shard is search idle", primary.hasRefreshPending());

        final Executor rejectingExecutor = command -> { throw new EsRejectedExecutionException("rejected for test"); };
        try (var mockLog = MockLog.capture(IndexShard.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "dispatch failure warning",
                    IndexShard.class.getCanonicalName(),
                    Level.WARN,
                    "ensureShardSearchActive could not dispatch to [*], running inline"
                )
            );

            final AtomicInteger invocations = new AtomicInteger();
            final AtomicBoolean registered = new AtomicBoolean();
            final CountDownLatch latch = new CountDownLatch(1);
            primary.ensureShardSearchActive(rejectingExecutor, wasRegistered -> {
                registered.set(wasRegistered);
                invocations.incrementAndGet();
                latch.countDown();
            });
            safeAwait(latch);
            assertTrue("a refresh was pending so the listener must have been registered as a refresh listener", registered.get());
            assertEquals("listener must be invoked exactly once when dispatch is rejected", 1, invocations.get());
            mockLog.assertAllExpectationsMatched();
        }
        closeShards(primary);
    }

    /**
     * The refresh that {@link IndexShard#ensureShardSearchActive} forks can still be queued when the shard closes. Closing detaches the
     * engine before it closes the refresh listeners, so the task finds a pending refresh location and no engine behind it, and must drop
     * the refresh rather than let the failure escape the refresh worker.
     */
    public void testEnsureShardSearchActiveIgnoresClosedEngineOnRefreshThread() throws Exception {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        // Released on every exit path below: an assertion failure while the refresh threads are held would otherwise leave them parked
        // until safeAwait times out, and each would then report a timeout that hides the real failure.
        final CountDownLatch releaseRefreshThreads = new CountDownLatch(1);
        final AtomicReference<Runnable> deferredClose = new AtomicReference<>();
        final PlainActionFuture<Void> closeFuture = new PlainActionFuture<>();
        try {
            recoverShardFromStore(primary);
            indexDoc(primary, "_doc", "0", "{\"foo\" : \"bar\"}");
            PlainActionFuture<Boolean> refreshed = new PlainActionFuture<>();
            primary.scheduledRefresh(refreshed);
            assertTrue(refreshed.actionGet());

            Settings searchIdleSettings = Settings.builder()
                .put(primary.indexSettings().getSettings())
                .put(IndexSettings.INDEX_SEARCH_IDLE_AFTER.getKey(), TimeValue.ZERO)
                .build();
            primary.indexSettings().getScopedSettings().applySettings(searchIdleSettings);
            indexDoc(primary, "_doc", "1", "{\"foo\" : \"bar\"}");
            PlainActionFuture<Boolean> deferred = new PlainActionFuture<>();
            primary.scheduledRefresh(deferred);
            assertFalse(deferred.actionGet());
            assertTrue("a refresh should be pending while the shard is search idle", primary.hasRefreshPending());

            // Hold every refresh thread so that the refresh forked below stays queued while the shard closes underneath it.
            final int refreshThreads = threadPool.info(ThreadPool.Names.REFRESH).getMax();
            final CountDownLatch refreshThreadsBusy = new CountDownLatch(refreshThreads);
            for (int i = 0; i < refreshThreads; i++) {
                threadPool.executor(ThreadPool.Names.REFRESH).execute(() -> {
                    refreshThreadsBusy.countDown();
                    safeAwait(releaseRefreshThreads);
                });
            }
            safeAwait(refreshThreadsBusy);

            primary.ensureShardSearchActive(ignored -> {});

            // Deferring the close executor keeps the shard in the state it passes through in production: the engine is already gone but
            // the refresh listeners have not fired yet, so the queued refresh still sees its pending location.
            primary.close("test", false, deferredClose::set, closeFuture);
            assertNotNull("close must hand the rest of the work to the close executor", deferredClose.get());
            assertNull("close must detach the engine before the close executor runs", primary.getEngineOrNull());
            assertTrue("the queued refresh must still see a pending refresh location", primary.hasRefreshPending());

            // A regression escapes the refresh worker, and the runner fails the test on any exception that leaves a thread, so that is
            // the real signal here. The expectation below covers the other half: the drop must stay silent rather than warn about a
            // shard that is simply going away.
            try (var mockLog = MockLog.capture(IndexShard.class)) {
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation(
                        "refresh failure warning",
                        IndexShard.class.getCanonicalName(),
                        Level.WARN,
                        "Failed to perform engine refresh"
                    )
                );
                releaseRefreshThreads.countDown();
                // Returns only once every refresh thread is idle, so the forked refresh has run by the time the expectation is checked.
                flushThreadPoolExecutor(threadPool, ThreadPool.Names.REFRESH);
                mockLog.assertAllExpectationsMatched();
            }
        } finally {
            releaseRefreshThreads.countDown();
            final Runnable completeClose = deferredClose.get();
            if (completeClose == null) {
                closeShards(primary);
            } else {
                IOUtils.close(() -> {
                    completeClose.run();
                    safeGet(closeFuture);
                }, primary.store());
            }
        }
    }

    /**
     * A refresh forked by {@link IndexShard#ensureShardSearchActive} that fails for a reason other than the shard closing must still be
     * reported, so that swallowing the close race does not also hide real refresh failures.
     */
    public void testEnsureShardSearchActiveLogsUnexpectedRefreshFailure() throws Exception {
        // The guard can only observe a synchronous throw: Engine#maybeRefresh is declared to throw, but InternalEngine completes its
        // listener on failure instead, and the forked call discards that listener. This pins the contract of the guard rather than a
        // failure mode InternalEngine can currently produce.
        final EngineFactory engineFactory = config -> new InternalEngine(config) {
            @Override
            public void maybeRefresh(String source, ActionListener<Engine.RefreshResult> listener) {
                if ("ensure-shard-search-active".equals(source)) {
                    throw new RuntimeException("simulated refresh failure");
                }
                super.maybeRefresh(source, listener);
            }
        };
        IndexShard primary = newStartedShard(true, Settings.EMPTY, engineFactory);
        indexDoc(primary, "_doc", "0");
        PlainActionFuture<Boolean> refreshed = new PlainActionFuture<>();
        primary.scheduledRefresh(refreshed);
        assertTrue(refreshed.actionGet());

        Settings searchIdleSettings = Settings.builder()
            .put(primary.indexSettings().getSettings())
            .put(IndexSettings.INDEX_SEARCH_IDLE_AFTER.getKey(), TimeValue.ZERO)
            .build();
        primary.indexSettings().getScopedSettings().applySettings(searchIdleSettings);
        indexDoc(primary, "_doc", "1");
        PlainActionFuture<Boolean> deferred = new PlainActionFuture<>();
        primary.scheduledRefresh(deferred);
        assertFalse(deferred.actionGet());
        assertTrue("a refresh should be pending while the shard is search idle", primary.hasRefreshPending());

        try (var mockLog = MockLog.capture(IndexShard.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "refresh failure warning",
                    IndexShard.class.getCanonicalName(),
                    Level.WARN,
                    "Failed to perform engine refresh"
                )
            );
            primary.ensureShardSearchActive(ignored -> {});
            flushThreadPoolExecutor(threadPool, ThreadPool.Names.REFRESH);
            mockLog.assertAllExpectationsMatched();
        } finally {
            // close on every exit path so that a failed expectation does not also leak the engine and store
            closeShards(primary);
        }
    }

    public void testRefreshIsNeededWithRefreshListeners() throws IOException, InterruptedException {
        IndexMetadata metadata = newTestIndexMetadata();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        Settings settings = metadata.getSettings();
        recoverShardFromStore(primary);
        indexDoc(primary, "_doc", "0", "{\"foo\" : \"bar\"}");
        assertTrue(primary.getEngine().refreshNeeded());
        PlainActionFuture<Boolean> future = new PlainActionFuture<>();
        primary.scheduledRefresh(future);
        assertTrue(future.actionGet());
        Engine.IndexResult doc = indexDoc(primary, "_doc", "1", "{\"foo\" : \"bar\"}");
        CountDownLatch latch = new CountDownLatch(1);
        if (randomBoolean()) {
            primary.addRefreshListener(doc.getTranslogLocation(), r -> latch.countDown());
        } else {
            primary.addRefreshListener(doc.getSeqNo(), randomBoolean(), ActionTestUtils.assertNoFailureListener(r -> latch.countDown()));
        }
        assertEquals(1, latch.getCount());
        assertTrue(primary.getEngine().refreshNeeded());
        PlainActionFuture<Boolean> future2 = new PlainActionFuture<>();
        primary.scheduledRefresh(future2);
        assertTrue(future2.actionGet());
        latch.await();

        IndexScopedSettings scopedSettings = primary.indexSettings().getScopedSettings();
        settings = Settings.builder().put(settings).put(IndexSettings.INDEX_SEARCH_IDLE_AFTER.getKey(), TimeValue.ZERO).build();
        scopedSettings.applySettings(settings);

        doc = indexDoc(primary, "_doc", "2", "{\"foo\" : \"bar\"}");
        CountDownLatch latch1 = new CountDownLatch(1);
        if (randomBoolean()) {
            primary.addRefreshListener(doc.getTranslogLocation(), r -> latch1.countDown());
        } else {
            primary.addRefreshListener(doc.getSeqNo(), randomBoolean(), ActionListener.running(latch1::countDown));
        }
        assertEquals(1, latch1.getCount());
        assertTrue(primary.getEngine().refreshNeeded());
        PlainActionFuture<Boolean> future3 = new PlainActionFuture<>();
        primary.scheduledRefresh(future3);
        assertTrue(future3.actionGet());
        latch1.await();
        closeShards(primary);
    }

    public void testFlushOnIdle() throws Exception {
        IndexShard shard = newStartedShard();
        for (int i = 0; i < 3; i++) {
            indexDoc(shard, "_doc", Integer.toString(i));
            shard.refresh("test"); // produce segments
        }
        List<Segment> segments = shard.segments();
        Set<String> names = new HashSet<>();
        for (Segment segment : segments) {
            assertFalse(segment.committed);
            assertTrue(segment.search);
            names.add(segment.getName());
        }
        assertEquals(3, segments.size());
        shard.flush(new FlushRequest());
        shard.forceMerge(new ForceMergeRequest().maxNumSegments(1).flush(false));
        shard.refresh("test");
        segments = shard.segments();
        for (Segment segment : segments) {
            if (names.contains(segment.getName())) {
                assertTrue(segment.committed);
                assertFalse(segment.search);
            } else {
                assertFalse(segment.committed);
                assertTrue(segment.search);
            }
        }
        assertEquals(4, segments.size());
        ReleaseCountingShardCodecState codecState = ShardCodecStateDirectory.getOrCreate(
            shard.store().directory(),
            ReleaseCountingShardCodecState.class,
            ReleaseCountingShardCodecState::new
        );

        shard.flushOnIdle(0);
        assertFalse(shard.isActive());

        assertBusy(() -> { // flush happens in the background using the flush threadpool
            List<Segment> segmentsAfterFlush = shard.segments();
            assertEquals(1, segmentsAfterFlush.size());
            for (Segment segment : segmentsAfterFlush) {
                assertTrue(segment.committed);
                assertTrue(segment.search);
            }
            assertThat("released once idle", codecState.released(), equalTo(1));
        });
        closeShards(shard);
    }

    /** Indexing that resumes while the idle flush is queued keeps the codecs' transient state. */
    public void testFlushOnIdleKeepsCodecStateIfIndexingResumed() throws Exception {
        IndexShard shard = newStartedShard();
        for (int i = 0; i < randomIntBetween(1, 5); i++) {
            indexDoc(shard, "_doc", Integer.toString(i));
        }
        ReleaseCountingShardCodecState codecState = ShardCodecStateDirectory.getOrCreate(
            shard.store().directory(),
            ReleaseCountingShardCodecState.class,
            ReleaseCountingShardCodecState::new
        );
        long periodicFlushes = shard.flushStats().getPeriodic();

        int flushThreads = threadPool.info(ThreadPool.Names.FLUSH).getMax();
        CountDownLatch flushThreadsBlocked = new CountDownLatch(flushThreads);
        CountDownLatch unblockFlushThreads = new CountDownLatch(1);
        try {
            for (int i = 0; i < flushThreads; i++) {
                threadPool.executor(ThreadPool.Names.FLUSH).execute(() -> {
                    flushThreadsBlocked.countDown();
                    safeAwait(unblockFlushThreads);
                });
            }
            safeAwait(flushThreadsBlocked);

            shard.flushOnIdle(0);
            assertFalse(shard.isActive());
            indexDoc(shard, "_doc", "resumed");
            assertTrue(shard.isActive());

            assertThat("idle flush is queued", shard.flushStats().getPeriodic(), equalTo(periodicFlushes));
            assertThat(codecState.released(), equalTo(0));
        } finally {
            unblockFlushThreads.countDown();
        }

        assertBusy(() -> assertThat(shard.flushStats().getPeriodic(), equalTo(periodicFlushes + 1)));
        assertThat("indexing resumed during the idle flush", codecState.released(), equalTo(0));
        closeShards(shard);
    }

    public void testFlushTimeExcludingWaiting() throws Exception {
        IndexShard shard = newStartedShard();
        for (int i = 0; i < randomIntBetween(4, 10); i++) {
            indexDoc(shard, "_doc", Integer.toString(i));
        }

        int numFlushes = randomIntBetween(2, 5);
        var flushesLatch = new CountDownLatch(numFlushes);
        var executor = Executors.newFixedThreadPool(numFlushes);
        try {
            for (int i = 0; i < numFlushes; i++) {
                executor.submit(() -> {
                    shard.flush(new FlushRequest().waitIfOngoing(true).force(true));
                    flushesLatch.countDown();
                });
            }
            safeAwait(flushesLatch);

            FlushStats flushStats = shard.flushStats();
            assertThat(
                "Flush time excluding waiting should be captured",
                flushStats.getTotalTimeExcludingWaitingOnLockMillis(),
                greaterThan(0L)
            );
            assertThat(
                "Flush time excluding waiting should be less or equal than the flush time with waiting",
                flushStats.getTotalTimeExcludingWaitingOnLockMillis(),
                lessThanOrEqualTo(flushStats.getTotalTime().millis())
            );
        } finally {
            closeShards(shard);
            executor.shutdown();
        }
    }

    @TestLogging(reason = "testing traces of concurrent flushes", value = "org.elasticsearch.index.engine.Engine:TRACE")
    public void testFlushOnIdleConcurrentFlushDoesNotWait() throws Exception {
        try (var mockLog = MockLog.capture(Engine.class)) {
            CountDownLatch readyToCompleteFlushLatch = new CountDownLatch(1);
            IndexShard shard = newStartedShard(false, Settings.EMPTY, config -> new InternalEngine(config) {
                @Override
                protected void commitIndexWriter(final IndexWriter writer, final Translog translog) throws IOException {
                    safeAwait(readyToCompleteFlushLatch);
                    super.commitIndexWriter(writer, translog);
                }
            });

            for (int i = 0; i < 3; i++) {
                indexDoc(shard, "_doc", Integer.toString(i));
            }

            // Issue the first flushOnIdle request. The flush happens in the background using the flush threadpool.
            // Then wait for log message that flush acquired lock immediately
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "should see first flush getting lock immediately",
                    Engine.class.getCanonicalName(),
                    Level.TRACE,
                    "acquired flush lock immediately"
                )
            );
            shard.flushOnIdle(0);
            assertFalse(shard.isActive());
            mockLog.awaitAllExpectationsMatched();

            // While the first flush is happening, index one more doc (to turn the shard's active flag to true),
            // and issue a second flushOnIdle request which should not wait for the ongoing flush
            indexDoc(shard, "_doc", Integer.toString(3));
            assertTrue(shard.isActive());
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "should see second flush returning since it will not wait for the ongoing flush",
                    Engine.class.getCanonicalName(),
                    Level.TRACE,
                    "detected an in-flight flush, not blocking to wait for it's completion"
                )
            );
            shard.flushOnIdle(0);
            mockLog.awaitAllExpectationsMatched();

            // A direct call to flush (with waitIfOngoing=false) should not wait and return immediately
            assertTrue(shard.flush(new FlushRequest().waitIfOngoing(false).force(false)).skippedDueToCollision());

            // Allow first flushOnIdle to complete
            readyToCompleteFlushLatch.countDown();

            // Wait for first flushOnIdle to log a message that it released the flush lock
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "should see first flush releasing lock",
                    Engine.class.getCanonicalName(),
                    Level.TRACE,
                    "released flush lock"
                )
            );
            mockLog.awaitAllExpectationsMatched();

            // The second flushOnIdle (that did not happen) should have turned the active flag to true
            assertTrue(shard.isActive());

            // After all the previous flushes are done, issue a final flush (for any remaining documents) that should be processed
            assertFalse(shard.flush(new FlushRequest()).skippedDueToCollision());

            closeShards(shard);
        }
    }

    public void testFlushOnIdleAfterOp() throws Exception {
        // Holding the write lock makes the index/delete op to halt before being processed by the engine
        final ReentrantReadWriteLock rwl = new ReentrantReadWriteLock();
        final ReleasableLock readLock = new ReleasableLock(rwl.readLock());
        final ReleasableLock writeLock = new ReleasableLock(rwl.writeLock());
        IndexShard shard = newStartedShard(true, Settings.EMPTY, new IndexingOperationListener() {
            @Override
            public Engine.Index preIndex(ShardId shardId, Engine.Index operation) {
                try (ReleasableLock lock = readLock.acquire()) {
                    return operation;
                }
            }

            @Override
            public Engine.Delete preDelete(ShardId shardId, Engine.Delete delete) {
                try (ReleasableLock lock = readLock.acquire()) {
                    return delete;
                }
            }
        });

        indexDoc(shard, "_doc", "0");
        indexDoc(shard, "_doc", "1");

        // Do a flush on idle
        long flushesBefore = shard.flushStats().getPeriodic();
        shard.flushOnIdle(0);
        assertBusy(() -> assertThat(shard.flushStats().getPeriodic(), equalTo(flushesBefore + 1)));
        assertFalse(shard.isActive());

        // Index or delete a doc and halt it before being processed by the engine
        boolean indexElseDelete = randomBoolean();
        Thread t = new Thread(() -> {
            try {
                if (indexElseDelete) {
                    indexDoc(shard, "_doc", "2");
                } else {
                    deleteDoc(shard, "0");
                }
            } catch (IOException e) {
                throw new AssertionError("failed while processing op [" + e.getMessage() + "]");
            }
        });
        try (ReleasableLock lock = writeLock.acquire()) {
            t.start();
            assertBusy(() -> assertThat(rwl.getQueueLength(), equalTo(1)));
            assertFalse(shard.isActive());
        } // Allow op to complete

        t.join();

        assertTrue(shard.isActive()); // should become active after the op has completed

        // Do a flush on idle
        shard.flushOnIdle(0);
        assertBusy(() -> assertThat(shard.flushStats().getPeriodic(), equalTo(flushesBefore + 2)));
        assertThat(shard.translogStats().getUncommittedOperations(), equalTo(0));
        assertFalse(shard.isActive());

        closeShards(shard);
    }

    @TestLogging(reason = "testing traces of concurrent flush and engine reset", value = "org.elasticsearch.index.shard.IndexShard:TRACE")
    public void testFlushOnIdleDoesNotWaitWhileEngineIsReset() throws Exception {
        final var preparedForReset = new AtomicBoolean();
        final var shard = newStartedShard(true, Settings.EMPTY, config -> {
            if (preparedForReset.get()) {
                return new ReadOnlyEngine(config, null, new TranslogStats(), false, Function.identity(), true, true);
            } else {
                return new InternalEngine(config) {
                    @Override
                    public void prepareForEngineReset() throws IOException {
                        assertTrue(preparedForReset.compareAndSet(false, true));
                    }
                };
            }
        });
        final var engineResetLock = shard.getEngine().getEngineConfig().getEngineResetLock();

        final var release = new CountDownLatch(1);
        final var reset = new PlainActionFuture<Void>();
        final var resetEngineThread = new Thread(() -> {
            try {
                shard.acquirePrimaryOperationPermit(reset.delegateFailure((l, permit) -> {
                    try (permit) {
                        shard.resetEngine(newEngine -> {
                            assertThat(engineResetLock.isWriteLockedByCurrentThread(), equalTo(true));
                            assertThat(newEngine, instanceOf(ReadOnlyEngine.class));
                            safeAwait(release);
                        });
                        assertThat(preparedForReset.get(), equalTo(true));
                        l.onResponse(null);
                    } catch (Exception e) {
                        l.onFailure(e);
                    }
                }), EsExecutors.DIRECT_EXECUTOR_SERVICE);
            } catch (Exception e) {
                reset.onFailure(e);
            }
        });
        resetEngineThread.start();

        assertBusy(() -> assertThat(engineResetLock.isWriteLocked(), equalTo(true)));

        try (var mockLog = MockLog.capture(IndexShard.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "should see flush on idle returning since it will not wait for the engine reset",
                    IndexShard.class.getCanonicalName(),
                    Level.TRACE,
                    "flush on idle skipped"
                )
            );
            shard.flushOnIdle(0);
            mockLog.awaitAllExpectationsMatched();
        }

        release.countDown();
        safeGet(reset);
        assertThat(engineResetLock.isWriteLocked(), equalTo(false));
        resetEngineThread.join();
        closeShards(shard);
    }

    public void testMultiplePeriodicFlushesCanBeTriggeredBeforeTheyAreDurable() throws Exception {
        List<ActionListener<Engine.FlushResult>> pendingListeners = Collections.synchronizedList(new ArrayList<>());
        // Ensure that a single document forces a flush after each write
        var indexSettings = Settings.builder()
            .put(INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(Translog.DEFAULT_HEADER_SIZE_IN_BYTES + 1))
            .build();
        var shardStarted = new AtomicBoolean();
        var flushExecutedBarrier = new CyclicBarrier(2);
        var shard = newStartedShard(true, indexSettings, config -> new InternalEngine(config) {
            @Override
            protected void flushHoldingLock(boolean force, boolean waitIfOngoing, FlushResultListener listener) {
                if (shardStarted.get()) {
                    super.flushHoldingLock(force, waitIfOngoing, FlushResultListener.NOOP);
                    pendingListeners.add(listener);
                    safeAwait(flushExecutedBarrier);
                } else {
                    super.flushHoldingLock(force, waitIfOngoing, listener);
                }
            }
        });
        shardStarted.set(true);

        int numberOfFlushes = randomIntBetween(5, 10);
        for (int i = 0; i < numberOfFlushes; i++) {
            indexDoc(shard, "_doc", Integer.toString(i));
            shard.afterWriteOperation();
            safeAwait(flushExecutedBarrier);
        }

        assertThat(pendingListeners.size(), is(numberOfFlushes));
        assertThat(shard.flushStats().getPeriodic(), is(equalTo(0L)));

        pendingListeners.forEach(l -> l.onResponse(new Engine.FlushResult(false, 1)));
        assertThat(shard.flushStats().getPeriodic(), is(equalTo((long) numberOfFlushes)));

        closeShards(shard);
    }

    public void testOnCloseStats() throws IOException {
        final IndexShard indexShard = newStartedShard(true);

        for (int i = 0; i < 3; i++) {
            indexDoc(indexShard, "_doc", "" + i, "{\"foo\" : \"" + randomAlphaOfLength(10) + "\"}");
            indexShard.refresh("test"); // produce segments
        }

        // check stats on closed and on opened shard
        if (randomBoolean()) {
            closeShards(indexShard);

            expectThrows(AlreadyClosedException.class, () -> indexShard.seqNoStats());
            expectThrows(AlreadyClosedException.class, () -> indexShard.commitStats());
            expectThrows(AlreadyClosedException.class, () -> indexShard.storeStats());

        } else {
            final SeqNoStats seqNoStats = indexShard.seqNoStats();
            assertThat(seqNoStats.getLocalCheckpoint(), equalTo(2L));

            final CommitStats commitStats = indexShard.commitStats();
            assertThat(commitStats.getGeneration(), equalTo(2L));

            final StoreStats storeStats = indexShard.storeStats();

            assertThat(storeStats.sizeInBytes(), greaterThan(0L));

            closeShards(indexShard);
        }

    }

    public void testSupplyTombstoneDoc() throws Exception {
        IndexShard shard = newStartedShard();
        String id = randomRealisticUnicodeOfLengthBetween(1, 10);
        ParsedDocument deleteTombstone = ParsedDocument.deleteTombstone(shard.indexSettings.seqNoIndexOptions(), id);
        assertThat(deleteTombstone.docs(), hasSize(1));
        LuceneDocument deleteDoc = deleteTombstone.docs().get(0);
        assertThat(
            deleteDoc.getFields().stream().map(IndexableField::name).toList(),
            containsInAnyOrder(
                IdFieldMapper.NAME,
                VersionFieldMapper.NAME,
                SeqNoFieldMapper.NAME,
                SeqNoFieldMapper.PRIMARY_TERM_NAME,
                SeqNoFieldMapper.TOMBSTONE_NAME
            )
        );
        assertThat(deleteDoc.getField(IdFieldMapper.NAME).binaryValue(), equalTo(Uid.encodeId(id)));
        assertThat(deleteDoc.getField(SeqNoFieldMapper.TOMBSTONE_NAME).numericValue().longValue(), equalTo(1L));

        final String reason = randomUnicodeOfLength(200);
        ParsedDocument noopTombstone = ParsedDocument.noopTombstone(shard.indexSettings.seqNoIndexOptions(), reason);
        assertThat(noopTombstone.docs(), hasSize(1));
        LuceneDocument noopDoc = noopTombstone.docs().get(0);
        assertThat(
            noopDoc.getFields().stream().map(IndexableField::name).toList(),
            containsInAnyOrder(
                VersionFieldMapper.NAME,
                SourceFieldMapper.NAME,
                SeqNoFieldMapper.TOMBSTONE_NAME,
                SeqNoFieldMapper.NAME,
                SeqNoFieldMapper.PRIMARY_TERM_NAME
            )
        );
        assertThat(noopDoc.getField(SeqNoFieldMapper.TOMBSTONE_NAME).numericValue().longValue(), equalTo(1L));
        assertThat(noopDoc.getField(SourceFieldMapper.NAME).binaryValue(), equalTo(new BytesRef(reason)));

        closeShards(shard);
    }

    public void testRollbackEngineToGlobalCheckpoint() throws Exception {
        IndexShard shard = newStartedShard(false);
        indexOnReplicaWithGaps(shard, between(0, 1000), Math.toIntExact(shard.getLocalCheckpoint()));
        long maxSeqNoBeforeRollback = shard.seqNoStats().getMaxSeqNo();
        final long globalCheckpoint = randomLongBetween(shard.getLastKnownGlobalCheckpoint(), shard.getLocalCheckpoint());
        shard.updateGlobalCheckpointOnReplica(globalCheckpoint, "test");
        Set<String> docBelowGlobalCheckpoint = getShardDocIDs(shard).stream()
            .filter(id -> Long.parseLong(id) <= globalCheckpoint)
            .collect(Collectors.toSet());
        TranslogStats translogStats = shard.translogStats();
        AtomicBoolean done = new AtomicBoolean();
        CountDownLatch latch = new CountDownLatch(1);
        Thread thread = new Thread(() -> {
            latch.countDown();
            int hitClosedExceptions = 0;
            while (done.get() == false) {
                try {
                    List<String> exposedDocIds = getDocIdAndSeqNos(shard, rarely()).stream().map(DocIdSeqNoAndSource::id).toList();
                    assertThat(
                        "every operations before the global checkpoint must be reserved",
                        docBelowGlobalCheckpoint,
                        everyItem(is(in(exposedDocIds)))
                    );
                } catch (AlreadyClosedException ignored) {
                    hitClosedExceptions++;
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            }
            // engine reference was switched twice: current read/write engine -> ready-only engine -> new read/write engine
            assertThat(hitClosedExceptions, lessThanOrEqualTo(2));
        });
        thread.start();
        latch.await();

        final CountDownLatch engineResetLatch = new CountDownLatch(1);
        shard.acquireAllReplicaOperationsPermits(shard.getOperationPrimaryTerm(), globalCheckpoint, 0L, ActionListener.wrap(r -> {
            try {
                shard.rollbackEngineToGlobalCheckpoint();
            } finally {
                r.close();
                engineResetLatch.countDown();
            }
        }, Assert::assertNotNull), TimeValue.timeValueMinutes(1L));
        engineResetLatch.await();
        assertThat(getShardDocIDs(shard), equalTo(docBelowGlobalCheckpoint));
        assertThat(shard.seqNoStats().getMaxSeqNo(), equalTo(globalCheckpoint));
        if (shard.indexSettings.isSoftDeleteEnabled()) {
            // we might have trimmed some operations if the translog retention policy is ignored (when soft-deletes enabled).
            assertThat(shard.translogStats().estimatedNumberOfOperations(), lessThanOrEqualTo(translogStats.estimatedNumberOfOperations()));
        } else {
            assertThat(shard.translogStats().estimatedNumberOfOperations(), equalTo(translogStats.estimatedNumberOfOperations()));
        }
        assertThat(shard.getMaxSeqNoOfUpdatesOrDeletes(), equalTo(maxSeqNoBeforeRollback));
        done.set(true);
        thread.join();
        closeShard(shard, false);
    }

    public void testResetEngine() throws Exception {
        var newEngineCreated = new CountDownLatch(2);
        var indexShard = newStartedShard(true, Settings.EMPTY, config -> {
            try {
                return new ReadOnlyEngine(config, null, new TranslogStats(), false, Function.identity(), true, true) {
                    @Override
                    public void prepareForEngineReset() throws IOException {}
                };
            } finally {
                newEngineCreated.countDown();
            }
        });
        var newEngineNotification = new CountDownLatch(1);
        indexShard.waitForEngineOrClosedShard(ActionListener.running(newEngineNotification::countDown));

        var onAcquired = new PlainActionFuture<Releasable>();
        indexShard.acquireAllPrimaryOperationsPermits(onAcquired, TimeValue.timeValueMinutes(1L));
        try (var permits = safeGet(onAcquired)) {
            indexShard.resetEngine(newEngine -> {});
        }
        safeAwait(newEngineCreated);
        safeAwait(newEngineNotification);
        closeShard(indexShard, false);
    }

    /**
     * This test simulates a scenario seen rarely in ConcurrentSeqNoVersioningIT. Closing a shard while engine is inside
     * rollbackEngineToGlobalCheckpoint can lead to check index failure in integration tests.
     */
    public void testCloseShardWhileRollbackEngine() throws Exception {
        CountDownLatch readyToCloseLatch = new CountDownLatch(1);
        CountDownLatch closeDoneLatch = new CountDownLatch(1);
        IndexShard shard = newStartedShard(false, Settings.EMPTY, config -> new InternalEngine(config) {
            @Override
            public void recoverFromTranslog(
                TranslogRecoveryRunner translogRecoveryRunner,
                long recoverUpToSeqNo,
                ActionListener<Void> listener
            ) {
                readyToCloseLatch.countDown();
                safeAwait(closeDoneLatch);
                super.recoverFromTranslog(translogRecoveryRunner, recoverUpToSeqNo, listener);
            }
        });

        Thread closeShardThread = new Thread(() -> {
            try {
                safeAwait(readyToCloseLatch);
                closeShardNoCheck(shard);
                // in integration tests, this is done as a listener on IndexService.
                MockFSDirectoryFactory.checkIndex(logger, shard.store(), shard.shardId);
            } catch (IOException e) {
                throw new AssertionError(e);
            } finally {
                closeDoneLatch.countDown();
            }
        });

        closeShardThread.start();

        final CountDownLatch engineResetLatch = new CountDownLatch(1);
        shard.acquireAllReplicaOperationsPermits(
            shard.getOperationPrimaryTerm(),
            shard.getLastKnownGlobalCheckpoint(),
            0L,
            ActionListener.wrap(r -> {
                try (r) {
                    shard.rollbackEngineToGlobalCheckpoint();
                } finally {
                    engineResetLatch.countDown();
                }
            }, Assert::assertNotNull),
            TimeValue.timeValueMinutes(1L)
        );

        safeAwait(engineResetLatch);

        closeShardThread.join();

        // close store.
        closeShard(shard, false);
    }

    /**
     * This test simulates a scenario seen rarely in ConcurrentSeqNoVersioningIT. While engine is inside
     * rollbackEngineToGlobalCheckpoint snapshot metadata could fail
     */
    public void testSnapshotWhileRollbackEngine() throws Exception {
        CountDownLatch readyToSnapshotLatch = new CountDownLatch(1);
        CountDownLatch snapshotDoneLatch = new CountDownLatch(1);
        IndexShard shard = newStartedShard(false, Settings.EMPTY, config -> new InternalEngine(config) {
            @Override
            public void recoverFromTranslog(
                TranslogRecoveryRunner translogRecoveryRunner,
                long recoverUpToSeqNo,
                ActionListener<Void> listener
            ) {
                super.recoverFromTranslog(translogRecoveryRunner, recoverUpToSeqNo, ActionListener.runAfter(listener, () -> {
                    readyToSnapshotLatch.countDown();
                    safeAwait(snapshotDoneLatch);
                }));
            }
        });

        indexOnReplicaWithGaps(shard, between(0, 1000), Math.toIntExact(shard.getLocalCheckpoint()));
        final long globalCheckpoint = randomLongBetween(shard.getLastKnownGlobalCheckpoint(), shard.getLocalCheckpoint());
        shard.updateGlobalCheckpointOnReplica(globalCheckpoint, "test");

        Thread snapshotThread = new Thread(() -> {
            try {
                safeAwait(readyToSnapshotLatch);
                shard.snapshotStoreMetadata();
                try (Engine.IndexCommitRef indexCommitRef = shard.acquireLastIndexCommit(randomBoolean())) {
                    shard.store().getMetadata(indexCommitRef.getIndexCommit());
                }
                try (Engine.IndexCommitRef indexCommitRef = shard.acquireSafeIndexCommit()) {
                    shard.store().getMetadata(indexCommitRef.getIndexCommit());
                }
            } catch (IOException e) {
                throw new AssertionError(e);
            } finally {
                snapshotDoneLatch.countDown();
            }
        });

        snapshotThread.start();

        final CountDownLatch engineResetLatch = new CountDownLatch(1);
        shard.acquireAllReplicaOperationsPermits(
            shard.getOperationPrimaryTerm(),
            shard.getLastKnownGlobalCheckpoint(),
            0L,
            ActionListener.wrap(r -> {
                try (r) {
                    shard.rollbackEngineToGlobalCheckpoint();
                } finally {
                    engineResetLatch.countDown();
                }
            }, Assert::assertNotNull),
            TimeValue.timeValueMinutes(1L)
        );

        engineResetLatch.await();

        snapshotThread.join();

        closeShard(shard, false);
    }

    public void testResetEngineWithBrokenTranslog() throws Exception {
        IndexShard shard = newStartedShard(false);
        updateMappings(
            shard,
            IndexMetadata.builder(shard.indexSettings.getIndexMetadata())
                .putMapping("{ \"properties\": { \"foo\":  { \"type\": \"text\"}}}")
                .build()
        );
        final List<Translog.Index> operations = Stream.concat(
            IntStream.range(0, randomIntBetween(0, 10))
                .mapToObj(
                    n -> new Translog.Index(
                        "1",
                        0,
                        shard.getPendingPrimaryTerm(),
                        1,
                        new BytesArray("{\"foo\" : \"bar\"}".getBytes(StandardCharsets.UTF_8)),
                        null,
                        -1
                    )
                ),
            // entries with corrupted source
            IntStream.range(0, randomIntBetween(1, 10))
                .mapToObj(
                    n -> new Translog.Index(
                        "1",
                        0,
                        shard.getPendingPrimaryTerm(),
                        1,
                        new BytesArray("{\"foo\" : \"bar}".getBytes(StandardCharsets.UTF_8)),
                        null,
                        -1
                    )
                )
        ).collect(Collectors.toCollection(ArrayList::new));
        Randomness.shuffle(operations);
        final CountDownLatch engineResetLatch = new CountDownLatch(1);
        shard.acquireAllReplicaOperationsPermits(
            shard.getOperationPrimaryTerm(),
            shard.getLastKnownGlobalCheckpoint(),
            0L,
            ActionTestUtils.assertNoFailureListener(r -> {
                try (r) {
                    Translog.Snapshot snapshot = TestTranslog.newSnapshotFromOperations(operations);
                    final DocumentParsingException error = expectThrows(
                        DocumentParsingException.class,
                        () -> shard.runTranslogRecovery(shard.getEngine(), snapshot, Engine.Operation.Origin.LOCAL_RESET, () -> {})
                    );
                    assertThat(error.getMessage(), containsString("failed to parse field [foo] of type [text]"));
                } finally {
                    engineResetLatch.countDown();
                }
            }),
            TimeValue.timeValueMinutes(1)
        );
        engineResetLatch.await();
        closeShards(shard);
    }

    public void testConcurrentAcquireAllReplicaOperationsPermitsWithPrimaryTermUpdate() throws Exception {
        final IndexShard replica = newStartedShard(false);
        indexOnReplicaWithGaps(replica, between(0, 1000), Math.toIntExact(replica.getLocalCheckpoint()));

        final int nbTermUpdates = randomIntBetween(1, 5);

        for (int i = 0; i < nbTermUpdates; i++) {
            long opPrimaryTerm = replica.getOperationPrimaryTerm() + 1;
            final long globalCheckpoint = replica.getLastKnownGlobalCheckpoint();
            final long maxSeqNoOfUpdatesOrDeletes = replica.getMaxSeqNoOfUpdatesOrDeletes();

            final int operations = scaledRandomIntBetween(5, 32);
            final CyclicBarrier barrier = new CyclicBarrier(1 + operations);
            final CountDownLatch latch = new CountDownLatch(operations);

            final Thread[] threads = new Thread[operations];
            for (int j = 0; j < operations; j++) {
                threads[j] = new Thread(() -> {
                    try {
                        barrier.await();
                    } catch (final BrokenBarrierException | InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                    replica.acquireAllReplicaOperationsPermits(
                        opPrimaryTerm,
                        globalCheckpoint,
                        maxSeqNoOfUpdatesOrDeletes,
                        new ActionListener<Releasable>() {
                            @Override
                            public void onResponse(final Releasable releasable) {
                                try (Releasable ignored = releasable) {
                                    assertThat(replica.getPendingPrimaryTerm(), greaterThanOrEqualTo(opPrimaryTerm));
                                    assertThat(replica.getOperationPrimaryTerm(), equalTo(opPrimaryTerm));
                                } finally {
                                    latch.countDown();
                                }
                            }

                            @Override
                            public void onFailure(final Exception e) {
                                try {
                                    throw new RuntimeException(e);
                                } finally {
                                    latch.countDown();
                                }
                            }
                        },
                        TimeValue.timeValueMinutes(30L)
                    );
                });
                threads[j].start();
            }
            barrier.await();
            latch.await();

            for (Thread thread : threads) {
                thread.join();
            }
        }

        closeShard(replica, false);
    }

    @Override
    public Settings threadPoolSettings() {
        return Settings.builder().put(super.threadPoolSettings()).put("thread_pool.estimated_time_interval", "5ms").build();
    }

    public void testTypelessGet() throws IOException {
        Settings settings = indexSettings(IndexVersion.current(), 1, 1).build();
        IndexMetadata metadata = IndexMetadata.builder("index")
            .putMapping("{ \"properties\": { \"foo\":  { \"type\": \"text\"}}}")
            .settings(settings)
            .primaryTerm(0, 1)
            .build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(shard);
        Engine.IndexResult indexResult = indexDoc(shard, "_doc", "0", "{\"foo\" : \"bar\"}");
        assertTrue(indexResult.isCreated());

        org.elasticsearch.index.engine.Engine.GetResult getResult = shard.get(
            new Engine.Get(true, true, "0"),
            SplitShardCountSummary.IRRELEVANT
        );
        assertTrue(getResult.exists());
        getResult.close();

        closeShards(shard);
    }

    public void testMget() throws IOException {
        AtomicInteger wrappedWithoutKeys = new AtomicInteger();
        AtomicInteger wrappedWithKeys = new AtomicInteger();
        CheckedFunction<DirectoryReader, DirectoryReader, IOException> wrapper = reader -> {
            IndexReader.CacheHelper cache = reader.getReaderCacheHelper();
            if (cache != null && cache.getKey() != null) {
                wrappedWithKeys.incrementAndGet();
            } else {
                wrappedWithoutKeys.incrementAndGet(); // for translog readers
            }
            return reader;
        };
        Settings settings = indexSettings(IndexVersion.current(), 1, 0).build();
        String mapping = """
            { "properties": {}}""";
        IndexMetadata metadata = IndexMetadata.builder("test").putMapping(mapping).settings(settings).primaryTerm(0, 1).build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, wrapper);
        recoverShardFromStore(shard);

        indexDoc(shard, "_doc", "test");
        // first realtime get to start tracking translog location
        try (var result = shard.get(new Engine.Get(true, true, "test"), SplitShardCountSummary.IRRELEVANT)) {
            assertTrue(result.exists());
        }
        indexDoc(shard, "_doc", "1");
        indexDoc(shard, "_doc", "3");
        shard.refresh("force");
        indexDoc(shard, "_doc", "0");
        indexDoc(shard, "_doc", "2");
        wrappedWithKeys.set(0);
        wrappedWithoutKeys.set(0);
        shard.mget(mget -> {
            try {
                indexDoc(shard, "_doc", "4");
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            try (var result = mget.get(new Engine.Get(randomBoolean(), randomBoolean(), "1"), SplitShardCountSummary.IRRELEVANT)) {
                assertTrue(result.exists());
                assertThat(wrappedWithKeys.get(), equalTo(1));
                assertThat(wrappedWithoutKeys.get(), equalTo(0));
            }
            try (var result = mget.get(new Engine.Get(false, false, "2"), SplitShardCountSummary.IRRELEVANT)) {
                assertFalse(result.exists());
                assertThat(wrappedWithKeys.get(), equalTo(1));
                assertThat(wrappedWithoutKeys.get(), equalTo(0));
            }
            try (var result = mget.get(new Engine.Get(true, true, "2"), SplitShardCountSummary.IRRELEVANT)) {
                assertTrue(result.exists());
                assertThat(wrappedWithKeys.get(), equalTo(1));
                assertThat(wrappedWithoutKeys.get(), equalTo(1));
            }
            try (var result = mget.get(new Engine.Get(randomBoolean(), randomBoolean(), "3"), SplitShardCountSummary.IRRELEVANT)) {
                assertTrue(result.exists());
                assertThat(wrappedWithKeys.get(), equalTo(1));
                assertThat(wrappedWithoutKeys.get(), equalTo(1));
            }

            try (var result = mget.get(new Engine.Get(true, true, "4"), SplitShardCountSummary.IRRELEVANT)) {
                assertTrue(result.exists());
                assertThat(wrappedWithKeys.get(), equalTo(1));
                assertThat(wrappedWithoutKeys.get(), equalTo(2));
            }

            shard.refresh("force");
            for (int i = 0; i < 5; i++) {
                try (
                    var result = mget.get(
                        new Engine.Get(randomBoolean(), randomBoolean(), Integer.toString(i)),
                        SplitShardCountSummary.IRRELEVANT
                    )
                ) {
                    assertTrue(result.exists());
                    assertThat(wrappedWithKeys.get(), equalTo(2));
                    assertThat(wrappedWithoutKeys.get(), equalTo(2));
                }
            }
            for (int i = 10; i < 15; i++) {
                try (
                    var result = mget.get(
                        new Engine.Get(randomBoolean(), randomBoolean(), Integer.toString(i)),
                        SplitShardCountSummary.IRRELEVANT
                    )
                ) {
                    assertFalse(result.exists());
                    assertThat(wrappedWithKeys.get(), equalTo(2));
                    assertThat(wrappedWithoutKeys.get(), equalTo(2));
                }
            }
        });
        closeShards(shard);
    }

    /**
     * Randomizes the usage of {@link IndexShard#acquireReplicaOperationPermit(long, long, long, ActionListener, Executor)} and
     * {@link IndexShard#acquireAllReplicaOperationsPermits(long, long, long, ActionListener, TimeValue)} in order to acquire a permit.
     */
    private void randomReplicaOperationPermitAcquisition(
        final IndexShard indexShard,
        final long opPrimaryTerm,
        final long globalCheckpoint,
        final long maxSeqNoOfUpdatesOrDeletes,
        final ActionListener<Releasable> listener
    ) {
        if (randomBoolean()) {
            indexShard.acquireReplicaOperationPermit(opPrimaryTerm, globalCheckpoint, maxSeqNoOfUpdatesOrDeletes, listener, writeExecutor);
        } else {
            final TimeValue timeout = TimeValue.timeValueSeconds(30L);
            indexShard.acquireAllReplicaOperationsPermits(opPrimaryTerm, globalCheckpoint, maxSeqNoOfUpdatesOrDeletes, listener, timeout);
        }
    }

    public void testDoNotTrimCommitsWhenOpenReadOnlyEngine() throws Exception {
        final IndexShard shard = newStartedShard(false, Settings.EMPTY, new InternalEngineFactory());
        long numDocs = randomLongBetween(1, 20);
        long seqNo = 0;
        for (long i = 0; i < numDocs; i++) {
            if (rarely()) {
                seqNo++; // create gaps in sequence numbers
            }
            shard.applyIndexOperationOnReplica(
                seqNo,
                shard.getOperationPrimaryTerm(),
                1,
                IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
                false,
                new SourceToParse(Long.toString(i), new BytesArray("{}"), XContentType.JSON)
            );
            shard.updateGlobalCheckpointOnReplica(shard.getLocalCheckpoint(), "test");
            if (randomInt(100) < 10) {
                shard.flush(new FlushRequest());
            }
            seqNo++;
        }
        shard.flush(new FlushRequest());
        assertThat(shard.docStats().getCount(), equalTo(numDocs));
        final ShardRouting replicaRouting = shard.routingEntry();
        ShardRouting readonlyShardRouting = shardRoutingBuilder(
            replicaRouting.shardId(),
            replicaRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        ).withRecoverySource(RecoverySource.ExistingStoreRecoverySource.INSTANCE).build();
        final IndexShard readonlyShard = reinitShard(
            shard,
            readonlyShardRouting,
            null,
            shard.indexSettings.getIndexMetadata(),
            engineConfig -> new ReadOnlyEngine(engineConfig, null, null, true, Function.identity(), true, randomBoolean()) {
                @Override
                protected void ensureMaxSeqNoEqualsToGlobalCheckpoint(SeqNoStats seqNoStats) {
                    // just like a following shard, we need to skip this check for now.
                }
            }
        );
        readonlyShard.markAsRecovering("store");
        recoverFromStore(readonlyShard);
        assertThat(readonlyShard.docStats().getCount(), equalTo(numDocs));
        closeShards(readonlyShard);
    }

    public void testCloseShardWhileEngineIsWarming() throws Exception {
        CountDownLatch warmerStarted = new CountDownLatch(1);
        CountDownLatch warmerBlocking = new CountDownLatch(1);
        IndexShard shard = newShard(true, Settings.EMPTY, config -> {
            Engine.Warmer warmer = reader -> {
                warmerStarted.countDown();
                safeAwait(warmerBlocking);
                config.getWarmer().warm(reader);
            };
            EngineConfig configWithWarmer = EngineConfig.builder(config)
                .warmer(warmer)
                .codecProvider(new CodecService(null, BigArrays.NON_RECYCLING_INSTANCE, null))
                .snapshotCommitSupplier(IndexModule.DEFAULT_SNAPSHOT_COMMIT_SUPPLIER)
                .indexDeletionPolicyWrapper(Function.identity())
                .build();
            return new InternalEngine(configWithWarmer);
        });
        Thread recoveryThread = new Thread(() -> {
            IndexShardClosedException indexShardClosedException = expectThrows(
                IndexShardClosedException.class,
                () -> recoverShardFromStore(shard)
            );
            Throwable[] suppressed = indexShardClosedException.getSuppressed();
            assertThat(suppressed.length, equalTo(1));
            assertThat(ExceptionsHelper.unwrap(suppressed[0], AlreadyClosedException.class), notNullValue());
        });
        recoveryThread.start();
        try {
            warmerStarted.await();
            closeShardNoCheck(shard);
            assertThat(shard.state, equalTo(IndexShardState.CLOSED));
        } finally {
            warmerBlocking.countDown();
        }
        recoveryThread.join();
        shard.store().close();
    }

    public void testRecordsForceMerges() throws IOException {
        IndexShard shard = newStartedShard(true);
        final String initialForceMergeUUID = ((InternalEngine) shard.getEngine()).getForceMergeUUID();
        assertThat(initialForceMergeUUID, nullValue());
        final ForceMergeRequest firstForceMergeRequest = new ForceMergeRequest().maxNumSegments(1);
        shard.forceMerge(firstForceMergeRequest);
        final String secondForceMergeUUID = ((InternalEngine) shard.getEngine()).getForceMergeUUID();
        assertThat(secondForceMergeUUID, notNullValue());
        assertThat(secondForceMergeUUID, equalTo(firstForceMergeRequest.forceMergeUUID()));
        final ForceMergeRequest secondForceMergeRequest = new ForceMergeRequest().maxNumSegments(1);
        shard.forceMerge(secondForceMergeRequest);
        final String thirdForceMergeUUID = ((InternalEngine) shard.getEngine()).getForceMergeUUID();
        assertThat(thirdForceMergeUUID, notNullValue());
        assertThat(thirdForceMergeUUID, not(equalTo(secondForceMergeUUID)));
        assertThat(thirdForceMergeUUID, equalTo(secondForceMergeRequest.forceMergeUUID()));
        final ForceMergeRequest onlyExpungeDeletesRequest = new ForceMergeRequest().onlyExpungeDeletes(true);
        shard.forceMerge(onlyExpungeDeletesRequest);
        final String fourthForceMergeUUID = ((InternalEngine) shard.getEngine()).getForceMergeUUID();
        assertThat(fourthForceMergeUUID, notNullValue());
        assertThat(fourthForceMergeUUID, not(equalTo(thirdForceMergeUUID)));
        assertThat(fourthForceMergeUUID, equalTo(onlyExpungeDeletesRequest.forceMergeUUID()));
        closeShards(shard);
    }

    public void testCloseShardWhileRetainingEngine() throws Exception {
        final var primary = newStartedShard(true);
        try {
            final var hold = new PlainActionFuture<Engine>();
            final var close = new PlainActionFuture<Void>();
            final var release = new CountDownLatch(1);

            final var holdEngineThread = new Thread(() -> {
                primary.withEngine(engine -> {
                    assertThat(engine, notNullValue());
                    EngineTestCase.ensureOpen(engine);
                    hold.onResponse(engine);

                    safeGet(close);

                    assertThat(primary.state(), equalTo(IndexShardState.CLOSED));
                    expectThrows(AlreadyClosedException.class, () -> primary.getEngine());
                    assertThat(primary.getEngineOrNull(), nullValue());

                    safeAwait(release);
                    return null;
                });
            });
            holdEngineThread.start();

            final var retainedInstance = asInstanceOf(InternalEngine.class, safeGet(hold));
            assertSame(retainedInstance, primary.getEngine());
            assertSame(retainedInstance, primary.getEngineOrNull());
            assertThat(primary.state(), equalTo(IndexShardState.STARTED));
            primary.withEngineOrNull(engine -> {
                assertSame(retainedInstance, engine);
                EngineTestCase.ensureOpen(engine);
                return null;
            });

            final var closeEngineThread = new Thread(() -> {
                try {
                    safeGet(hold);

                    assertThat(primary.getEngineResetLock().isReadLocked(), equalTo(true));

                    closeShardNoCheck(primary);

                    assertThat(primary.state(), equalTo(IndexShardState.CLOSED));
                    expectThrows(AlreadyClosedException.class, () -> primary.getEngine());
                    assertThat(primary.getEngineOrNull(), nullValue());

                    close.onResponse(null);
                } catch (IOException e) {
                    close.onFailure(e);
                }
            });
            closeEngineThread.start();
            safeGet(close);

            assertThat(primary.state(), equalTo(IndexShardState.CLOSED));
            expectThrows(AlreadyClosedException.class, () -> primary.getEngine());
            assertThat(primary.getEngineOrNull(), nullValue());
            expectThrows(
                AlreadyClosedException.class,
                () -> primary.withEngine(engine -> { throw new AssertionError("should have thrown"); })
            );
            primary.withEngineOrNull(engine -> {
                assertThat(engine, nullValue());
                return null;
            });

            closeEngineThread.join();
            release.countDown();
            holdEngineThread.join();
        } finally {
            IOUtils.close(primary.store());
        }
    }

    public void testResetEngineWhileRetainingEngine() throws Exception {
        final var preparedForReset = new AtomicBoolean();
        final var shard = newStartedShard(true, Settings.EMPTY, config -> {
            if (preparedForReset.get()) {
                return new ReadOnlyEngine(config, null, new TranslogStats(), false, Function.identity(), true, true);
            } else {
                return new InternalEngine(config) {
                    @Override
                    public void prepareForEngineReset() throws IOException {
                        assertTrue(preparedForReset.compareAndSet(false, true));
                    }
                };
            }
        });
        final var engineResetLock = shard.getEngine().getEngineConfig().getEngineResetLock();

        final var release = new CountDownLatch(1);
        final var hold = new PlainActionFuture<Engine>();
        final var holdEngineThread = new Thread(() -> {
            shard.withEngine(engine -> {
                assertThat(engine, notNullValue());
                EngineTestCase.ensureOpen(engine);
                hold.onResponse(engine);
                safeAwait(release);
                return null;
            });
        });
        holdEngineThread.start();
        var retainedInstance = safeGet(hold);

        var currentInstance = shard.getEngine();
        assertThat(currentInstance, instanceOf(InternalEngine.class));
        assertThat(currentInstance, sameInstance(retainedInstance));

        final var reset = new PlainActionFuture<Void>();
        final var resetEngineThread = new Thread(() -> {
            try {
                safeGet(hold);
                shard.acquirePrimaryOperationPermit(reset.delegateFailure((l, permit) -> {
                    try (permit) {
                        shard.resetEngine(newEngine -> {
                            assertThat(engineResetLock.isWriteLockedByCurrentThread(), equalTo(true));
                            assertThat(newEngine, instanceOf(ReadOnlyEngine.class));
                        });
                        assertThat(preparedForReset.get(), equalTo(true));
                        l.onResponse(null);
                    } catch (Exception e) {
                        l.onFailure(e);
                    }
                }), EsExecutors.DIRECT_EXECUTOR_SERVICE);
            } catch (Exception e) {
                reset.onFailure(e);
            }
        });
        resetEngineThread.start();

        assertBusy(() -> assertThat(engineResetLock.getQueuedWriterThreads(), hasItem(resetEngineThread)));
        assertThat(engineResetLock.isReadLocked(), equalTo(true));

        release.countDown();
        safeGet(reset);

        assertThat(preparedForReset.get(), equalTo(true));

        holdEngineThread.join();
        resetEngineThread.join();

        closeShards(shard);
    }

    public void testTryWithEngineOrNull() throws Exception {
        final var preparedForReset = new AtomicBoolean();
        final var shard = newStartedShard(true, Settings.EMPTY, config -> {
            if (preparedForReset.get()) {
                return new ReadOnlyEngine(config, null, new TranslogStats(), false, Function.identity(), true, true);
            } else {
                return new InternalEngine(config) {
                    @Override
                    public void prepareForEngineReset() throws IOException {
                        assertTrue(preparedForReset.compareAndSet(false, true));
                    }
                };
            }
        });
        final var engineResetLock = shard.getEngine().getEngineConfig().getEngineResetLock();

        final var release = new CountDownLatch(1);
        final var reset = new PlainActionFuture<Void>();
        final var resetEngineThread = new Thread(() -> {
            try {
                shard.acquirePrimaryOperationPermit(reset.delegateFailure((l, permit) -> {
                    try (permit) {
                        shard.resetEngine(newEngine -> {
                            assertThat(engineResetLock.isWriteLockedByCurrentThread(), equalTo(true));
                            assertThat(newEngine, instanceOf(ReadOnlyEngine.class));
                            safeAwait(release);
                        });
                        assertThat(preparedForReset.get(), equalTo(true));
                        l.onResponse(null);
                    } catch (Exception e) {
                        l.onFailure(e);
                    }
                }), EsExecutors.DIRECT_EXECUTOR_SERVICE);
            } catch (Exception e) {
                reset.onFailure(e);
            }
        });
        resetEngineThread.start();

        assertBusy(() -> assertThat(engineResetLock.isWriteLocked(), equalTo(true)));

        shard.tryWithEngineOrNull(engine -> {
            assertNull(engine);
            assertThat(engineResetLock.isReadLocked(), equalTo(false));
            assertThat(engineResetLock.isWriteLocked(), equalTo(true));
            return null;
        });

        release.countDown();
        safeGet(reset);
        assertThat(engineResetLock.isWriteLocked(), equalTo(false));

        shard.tryWithEngineOrNull(engine -> {
            assertThat(engine, instanceOf(ReadOnlyEngine.class));
            assertThat(engineResetLock.isReadLocked(), equalTo(true));
            assertThat(engineResetLock.isWriteLocked(), equalTo(false));
            return null;
        });

        resetEngineThread.join();
        closeShards(shard);
    }

    public void testReentrantEngineReadLockAcquisitionInRefreshListener() throws Exception {
        final var lazyShard = new AtomicReference<IndexShard>();
        final var lazyEngineConfig = new AtomicReference<EngineConfig>();

        final var refreshStarted = new CountDownLatch(1);
        final var blockRefresh = new AtomicBoolean();
        final var unblockRefresh = new CountDownLatch(1);

        final var getFromTranslogStarted = new CountDownLatch(1);
        final var getFromTranslogResult = new PlainActionFuture<Boolean>();

        final var resetStarted = new CountDownLatch(1);

        // Refresh listener that blocks on purpose (so it holds the refresh lock) and acquires the engine read lock in a reentrant manner
        final var blockingRefreshListener = new ReferenceManager.RefreshListener() {
            @Override
            public void beforeRefresh() throws IOException {
                if (blockRefresh.get()) {
                    try {
                        var shard = lazyShard.get();
                        assertThat(shard, notNullValue());

                        // Asserts that the refresh is triggered by the test and not something else
                        assertThat(Thread.currentThread().toString(), containsStringIgnoringCase(getTestClass().getSimpleName()));

                        // Asserts the current thread holds the engine read lock
                        var engineResetLock = lazyEngineConfig.get().getEngineResetLock();
                        assertThat(engineResetLock.isReadLockedByCurrentThread(), equalTo(true));

                        refreshStarted.countDown();
                        safeAwait(getFromTranslogStarted);

                        // A this stage, getThread is blocked on the refresh lock held by the current thread
                        assertBusy(() -> assertThat(engineResetLock.getReadLockCount(), greaterThanOrEqualTo(2)));
                        assertThat(getFromTranslogResult.isDone(), equalTo(false));

                        // Waits for the resetThread
                        safeAwait(resetStarted);

                        // The resetThread waits for the engine write lock, blocking new non-reentrant engine read lock acquisitions
                        assertBusy(() -> assertThat(engineResetLock.getQueuedWriterThreads(), hasSize(1)));

                        // Ensure that accessing the engine from a refresh listener works, even if another thread (like resetThread) is
                        // waiting for the engine write lock. If we were not acquiring the engine read lock when refreshing the reader,
                        // we would deadlock here.
                        var localCheckpoint = shard.withEngine(engine -> engine.getProcessedLocalCheckpoint());
                        assertThat(localCheckpoint, greaterThan(SequenceNumbers.NO_OPS_PERFORMED));

                        // Also test `getEngine`
                        var internalEngine = asInstanceOf(InternalEngine.class, shard.getEngine());
                        assertThat(internalEngine.getTranslogStats().getUncommittedOperations(), equalTo(1));

                        // Don't block refresh again (it will flush and refresh later in prepareEngineForReset)
                        blockRefresh.set(false);

                        safeAwait(unblockRefresh);
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                }
            }

            @Override
            public void afterRefresh(boolean didRefresh) throws IOException {}
        };

        final var preparedForReset = new AtomicBoolean();
        final var shard = newShard(true, Settings.EMPTY, config -> {
            if (preparedForReset.get()) {
                return new ReadOnlyEngine(config, null, new TranslogStats(), false, Function.identity(), true, true);
            } else {
                var internalRefreshListeners = new ArrayList<ReferenceManager.RefreshListener>();
                internalRefreshListeners.add(blockingRefreshListener);
                internalRefreshListeners.addAll(config.getInternalRefreshListener());

                var engineConfigWithBlockingRefreshListener = EngineConfig.builder(config)
                    .internalRefreshListener(internalRefreshListeners)
                    .codecProvider(new CodecService(null, BigArrays.NON_RECYCLING_INSTANCE, null))
                    .snapshotCommitSupplier(IndexModule.DEFAULT_SNAPSHOT_COMMIT_SUPPLIER)
                    .indexDeletionPolicyWrapper(Function.identity())
                    .build();
                lazyEngineConfig.set(engineConfigWithBlockingRefreshListener);
                return new InternalEngine(engineConfigWithBlockingRefreshListener) {
                    @Override
                    public void prepareForEngineReset() throws IOException {
                        flush(true, true);
                        assertTrue(preparedForReset.compareAndSet(false, true));
                    }
                };
            }
        });
        try {
            recoverShardFromStore(shard);
            blockRefresh.set(true);
            lazyShard.set(shard);

            // Index a doc with an auto-generated idea makes the version map unsafe, and the realtime get will have to refresh
            var index = indexDoc(shard, "_doc", null /* auto-generated id */);
            assertThat(index.isCreated(), equalTo(true));

            // Trigger a refresh
            var refreshThread = new Thread(() -> shard.refresh("test"));
            refreshThread.start();

            // Wait for the refresh listener to hold the resfresh lock and the engine read lock
            safeAwait(refreshStarted);

            // While refresh is blocked holding the locks, triggers a getFromTranslog() that will refresh-blocking in another thread
            var getThread = new Thread(() -> {
                shard.withEngine(engine -> {
                    getFromTranslogStarted.countDown();
                    try (
                        // Will block on the refresh lock
                        var getResult = engine.get(
                            new Engine.Get(true, false, index.getId()),
                            shard.mapperService().mappingLookup(),
                            shard.mapperService().documentParser(),
                            SplitShardCountSummary.IRRELEVANT,
                            searcher -> searcher
                        )
                    ) {
                        assertThat(getResult, notNullValue());
                        getFromTranslogResult.onResponse(getResult.exists());
                        return null;
                    }
                });
            });
            getThread.start();

            final var engineResetLock = lazyEngineConfig.get().getEngineResetLock();
            safeAwait(getFromTranslogStarted);

            // Resets the engine to have a thread waiting for the engine write lock (this will block non-reentrant read lock acquisitions)
            final var reset = new PlainActionFuture<Void>();
            final var resetEngineThread = new Thread(() -> {
                resetStarted.countDown();
                try {
                    shard.acquirePrimaryOperationPermit(reset.delegateFailure((l, permit) -> {
                        try (permit) {
                            shard.resetEngine(newEngine -> {
                                assertThat(newEngine.getEngineConfig().getEngineResetLock(), sameInstance(engineResetLock));
                                assertThat(engineResetLock.isWriteLockedByCurrentThread(), equalTo(true));
                                assertThat(newEngine, instanceOf(ReadOnlyEngine.class));
                                assertThat(getFromTranslogResult.isDone(), equalTo(true));
                            });
                            assertThat(preparedForReset.get(), equalTo(true));
                            l.onResponse(null);
                        } catch (Exception e) {
                            l.onFailure(e);
                        }
                    }), EsExecutors.DIRECT_EXECUTOR_SERVICE);
                } catch (Exception e) {
                    reset.onFailure(e);
                }
            });
            resetEngineThread.start();

            safeAwait(resetStarted);

            // A this stage, getThread is blocked by refreshThread, and boths threads block resetEngineThread
            assertThat(getFromTranslogResult.isDone(), equalTo(false));

            assertBusy(() -> assertThat(engineResetLock.getReadLockCount(), greaterThanOrEqualTo(2)));
            assertBusy(() -> assertThat(engineResetLock.getQueuedWriterThreads(), hasItem(resetEngineThread)));
            assertThat(engineResetLock.isWriteLocked(), equalTo(false));
            assertThat(engineResetLock.isReadLocked(), equalTo(true));

            unblockRefresh.countDown();

            safeGet(reset);

            resetEngineThread.join();
            refreshThread.join();
            getThread.join();
        } finally {
            closeShards(shard);
        }
    }

    public void testShardExposesWriteLoadStats() throws Exception {
        final IndexShard primary = newStartedShard(
            true,
            Settings.builder().put(IndexSettings.INDEX_TRANSLOG_FLUSH_THRESHOLD_AGE_SETTING.getKey(), TimeValue.timeValueHours(1)).build()
        );
        for (int i = 0; i < 10; i++) {
            indexDoc(primary, "_doc", "primary-" + i);
        }

        final FakeClock fakeClock = new FakeClock();
        final ShardRouting shardRouting = shardRoutingBuilder(
            primary.shardId(),
            randomAlphaOfLength(10),
            false,
            ShardRoutingState.INITIALIZING
        ).withRecoverySource(RecoverySource.PeerRecoverySource.INSTANCE).build();
        final ShardId shardId = shardRouting.shardId();
        final NodeEnvironment.DataPath dataPath = new NodeEnvironment.DataPath(createTempDir());
        final ShardPath shardPath = new ShardPath(false, dataPath.resolve(shardId), dataPath.resolve(shardId), shardId);
        final IndexShard replicaShard = newShard(
            shardRouting,
            DiscoveryNodeUtils.builder(primary.routingEntry().currentNodeId()).build(),
            shardPath,
            primary.indexSettings().getIndexMetadata(),
            null,
            null,
            new InternalEngineFactory(),
            NOOP_GCP_SYNCER,
            RetentionLeaseSyncer.EMPTY,
            IndexEventListener.NOOP,
            fakeClock,
            Collections.emptyList(),
            // Use a listener to advance the fake clock once per indexing operation:
            new IndexingOperationListener() {
                @Override
                public Engine.Index preIndex(ShardId shardId, Engine.Index operation) {
                    fakeClock.advance(1);
                    return IndexingOperationListener.super.preIndex(shardId, operation);
                }
            }
        );

        // Now simulate that each operation takes 1 minute to complete.
        // This applies both for replaying translog ops and new indexing ops
        fakeClock.setTickLength(TimeValue.timeValueMinutes(1));

        final CyclicBarrier barrier = new CyclicBarrier(2);
        final CountDownLatch concurrentIndexingFinished = new CountDownLatch(1);
        // Index some documents concurrently while the shard is replaying the primary
        // translog operations to ensure that those are not accounted to compute the
        // shard write load.
        final Thread indexingThread = new Thread(() -> {
            try {
                barrier.await(10, TimeUnit.SECONDS);
                for (int i = 1; i <= 10; i++) {
                    long seqNo = primary.seqNoStats().getMaxSeqNo() + i;
                    replicaShard.applyIndexOperationOnReplica(
                        seqNo,
                        primaryTerm,
                        1,
                        IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
                        false,
                        new SourceToParse("id-" + seqNo, new BytesArray("{}"), XContentType.JSON)
                    );
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            } finally {
                concurrentIndexingFinished.countDown();
            }
        });
        indexingThread.start();

        final var recoveryFinishedLatch = new CountDownLatch(1);
        final var recoveryListener = new RecoveryListener() {
            @Override
            public void onRecoveryDone(
                RecoveryState state,
                ShardLongFieldRange timestampMillisFieldRange,
                ShardLongFieldRange eventIngestedMillisFieldRange
            ) {
                recoveryFinishedLatch.countDown();
            }

            @Override
            public void onRecoveryFailure(RecoveryFailedException e, FailureStrategy failureStrategy) {
                assert false : "Unexpected failure";
            }
        };
        recoverReplica(replicaShard, primary, (r, sourceNode) -> new RecoveryTarget(r, sourceNode, 0L, null, null, recoveryListener) {
            @Override
            public void indexTranslogOperations(
                List<Translog.Operation> operations,
                int totalTranslogOps,
                long maxSeenAutoIdTimestampOnPrimary,
                long maxSeqNoOfDeletesOrUpdatesOnPrimary,
                RetentionLeases retentionLeases,
                long mappingVersionOnPrimary,
                ActionListener<Long> listener
            ) {
                try {
                    barrier.await(10, TimeUnit.SECONDS);
                    assertTrue(concurrentIndexingFinished.await(10, TimeUnit.SECONDS));
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                super.indexTranslogOperations(
                    operations,
                    totalTranslogOps,
                    maxSeenAutoIdTimestampOnPrimary,
                    maxSeqNoOfDeletesOrUpdatesOnPrimary,
                    retentionLeases,
                    mappingVersionOnPrimary,
                    listener
                );
            }
        }, true, true);
        recoveryFinishedLatch.await();

        fakeClock.setTickLength(TimeValue.ZERO);
        final IndexingStats indexingStatsBeforeIndexingDocs = replicaShard.indexingStats();
        assertThat(indexingStatsBeforeIndexingDocs.getTotal().getWriteLoad(), is(equalTo(0.0)));
        assertThat(indexingStatsBeforeIndexingDocs.getTotal().getRecentWriteLoad(), is(equalTo(0.0)));
        assertThat(indexingStatsBeforeIndexingDocs.getTotal().getPeakWriteLoad(), is(equalTo(0.0)));

        // Now simulate that each operation takes 1 second to complete.
        fakeClock.setTickLength(TimeValue.timeValueSeconds(1));
        final int numberOfDocs = randomIntBetween(5, 10);
        for (int i = 0; i < numberOfDocs; i++) {
            long seqNo = replicaShard.seqNoStats().getMaxSeqNo() + 1;
            replicaShard.applyIndexOperationOnReplica(
                seqNo,
                primaryTerm,
                1,
                IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
                false,
                new SourceToParse("id-" + seqNo, new BytesArray("{}"), XContentType.JSON)
            );
        }

        fakeClock.setTickLength(TimeValue.ZERO);
        final IndexingStats indexingStatsAfterIndexingDocs = replicaShard.indexingStats();
        // We advanced the clock only during the index operation, so all elapsed time was spent indexing, and the write load is exactly 1.0:
        assertThat(indexingStatsAfterIndexingDocs.getTotal().getWriteLoad(), is(equalTo(1.0)));
        // The EWMR should give approximately the same value, but with only a few increments there will be some difference:
        double recentWriteLoad = indexingStatsAfterIndexingDocs.getTotal().getRecentWriteLoad();
        assertThat(recentWriteLoad, is(closeTo(1.0, 0.002)));
        // This will also be the peak value:
        assertThat(indexingStatsAfterIndexingDocs.getTotal().getPeakWriteLoad(), equalTo(recentWriteLoad));

        closeShards(primary, replicaShard);
    }

    public void testShardExposesWriteLoadStats_variableRates() throws IOException {
        long recentLoadHalfLifeNanos = IndexingStatsSettings.RECENT_WRITE_LOAD_HALF_LIFE_DEFAULT.nanos();
        long clockTickNanos = recentLoadHalfLifeNanos / 100; // Take exactly 1000 ticks to make one half life
        FakeClock fakeClock = new FakeClock();
        fakeClock.setTickLength(TimeValue.timeValueNanos(clockTickNanos));

        ShardId shardId = new ShardId("index", "_na_", 0);
        NodeEnvironment.DataPath dataPath = new NodeEnvironment.DataPath(createTempDir());
        ShardRouting shardRouting = shardRoutingBuilder(shardId, randomAlphaOfLength(10), true, ShardRoutingState.INITIALIZING)
            .withRecoverySource(RecoverySource.EmptyStoreRecoverySource.INSTANCE)
            .build();
        IndexShard shard = newShard(
            shardRouting,
            null,
            new ShardPath(false, dataPath.resolve(shardId), dataPath.resolve(shardId), shardId),
            IndexMetadata.builder("index")
                .settings(indexSettings(1, 0).put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build())
                .primaryTerm(0, primaryTerm)
                .build(),
            null,
            null,
            new InternalEngineFactory(),
            NOOP_GCP_SYNCER,
            RetentionLeaseSyncer.EMPTY,
            IndexEventListener.NOOP,
            fakeClock,
            Collections.emptyList(),
            // Use a listener to advance the fake clock once per indexing operation:
            new IndexingOperationListener() {
                @Override
                public Engine.Index preIndex(ShardId shardId, Engine.Index operation) {
                    fakeClock.advance(1);
                    return IndexingOperationListener.super.preIndex(shardId, operation);
                }
            }
        );
        recoverShardFromStore(shard);

        // PHASE ONE: Do 450 index operations. Advance clock one tick during each operation and one tick between each operation.
        // Elapsed time in phase: 900 ticks.
        // Load during phase: 0.5.
        for (int i = 0; i < 450; i++) {
            indexDoc(shard, "_doc", "phase-1-" + i);
            fakeClock.advance(1);
        }
        IndexingStats stats1 = shard.indexingStats();
        // We have had a consistent load of 0.5 so far, so all load stats should give this, although the EWMR will only be approximate.
        assertThat(stats1.getTotal().getWriteLoad(), equalTo(0.5));
        double recentWriteLoad1 = stats1.getTotal().getRecentWriteLoad();
        assertThat(recentWriteLoad1, closeTo(0.5, 0.002));
        // The peak should be equal to this:
        assertThat(stats1.getTotal().getPeakWriteLoad(), equalTo(recentWriteLoad1));

        // PHASE TWO: Do 25 operations. Advance clock one tick during each operation and three ticks between each operation.
        // Elapsed time in phase: 100 ticks.
        // Load during phase: 0.25.
        for (int i = 0; i < 25; i++) {
            indexDoc(shard, "_doc", "phase-2-" + i);
            fakeClock.advance(3);
        }
        IndexingStats stats2 = shard.indexingStats();
        // We had a load of 0.5 for 900 ticks and 0.25 for 100 ticks, so the all-time load is 0.5 * 0.9 + 0.25 * 0.1 = 0.475:
        assertThat(stats2.getTotal().getWriteLoad(), equalTo(0.475));
        // That is 0.5 for 9 half-lives (a long time) and 0.25 for one half-life, so the EWMR is halfway between the two, 0.375
        assertThat(stats2.getTotal().getRecentWriteLoad(), closeTo(0.375, 0.002));
        // The new EWMR is lower than the previous one, so the peak should be equal to the previous peak:
        assertThat(stats2.getTotal().getPeakWriteLoad(), equalTo(recentWriteLoad1));

        // PHASE THREE: Do 1000 operations. Advance clock one tick during each operation only.
        // Elapsed time in phase: 10-0 ticks.
        // Load during phase: 1.0.
        for (int i = 0; i < 1000; i++) {
            indexDoc(shard, "_doc", "phase-3-" + i);
        }
        IndexingStats stats3 = shard.indexingStats();
        // We had a load of 0.5 for 900 ticks, 0.25 for 100 ticks, and 1.0 for 1000 ticks...
        // ...so the all-time load is 0.5 * 0.45 + 0.25 * 0.05 + 1.0 * 0.5 = 0.7375:
        assertThat(stats3.getTotal().getWriteLoad(), equalTo(0.7375));
        // That load of 1.0 lasted 10 half-lives (a long time), to the EWMR is approximately 1.0:
        double recentWriteLoad3 = stats3.getTotal().getRecentWriteLoad();
        assertThat(recentWriteLoad3, closeTo(1.0, 0.003));
        // This EWMR is the highest we've seen so far, so should be the new peak:
        assertThat(stats3.getTotal().getPeakWriteLoad(), equalTo(recentWriteLoad3));

        closeShards(shard);
    }

    public void testPostRecoverySkipsWriteLockByDefault() throws Exception {
        final var postRecoveryRefreshes = new AtomicInteger();
        final IndexShard shard = newStartedShard(true, Settings.EMPTY, config -> new InternalEngine(config) {
            @Override
            public RefreshResult refresh(String source) {
                if ("post_recovery".equals(source)) {
                    assertFalse(engineConfig.getEngineResetLock().isWriteLockedByCurrentThread());
                    assertTrue(engineConfig.getEngineResetLock().isReadLockedByCurrentThread());
                    postRecoveryRefreshes.incrementAndGet();
                }
                return super.refresh(source);
            }
        });
        assertThat(postRecoveryRefreshes.get(), equalTo(1));
        closeShard(shard, false);
    }

    public void testPostRecoveryAcquiresWriteLockWhenRequired() throws Exception {
        final var postRecoveryRefreshes = new AtomicInteger();
        final IndexShard shard = newStartedShard(true, Settings.EMPTY, config -> new InternalEngine(config) {
            @Override
            public Lock postRecoveryRefreshLock() {
                return engineConfig.getEngineResetLock().writeLock();
            }

            @Override
            public RefreshResult refresh(String source) {
                if ("post_recovery".equals(source)) {
                    assertTrue(engineConfig.getEngineResetLock().isWriteLockedByCurrentThread());
                    postRecoveryRefreshes.incrementAndGet();
                }
                return super.refresh(source);
            }
        });
        assertThat(postRecoveryRefreshes.get(), equalTo(1));
        closeShard(shard, false);
    }

    static class FakeClock implements LongSupplier {
        private final AtomicLong currentRelativeTime = new AtomicLong();
        private volatile TimeValue tickLength = TimeValue.ZERO;

        @Override
        public long getAsLong() {
            return currentRelativeTime.get();
        }

        void setTickLength(TimeValue tickLength) {
            this.tickLength = tickLength;
        }

        public void advance(int ticks) {
            currentRelativeTime.addAndGet(ticks * tickLength.nanos());
        }
    }

    private static void blockingCallRelocated(
        IndexShard indexShard,
        ShardRouting routing,
        CheckedBiConsumer<ReplicationTracker.PrimaryContext, ActionListener<Void>, Exception> consumer
    ) {
        safeAwait(
            (ActionListener<Void> listener) -> indexShard.relocated(
                routing.relocatingNodeId(),
                routing.getTargetRelocatingShard().allocationId().getId(),
                consumer,
                listener
            )
        );
    }

    /**
     * Sources that parse as their declared content type, but whose first bytes do not show any type.
     */
    private static final List<Tuple<XContentType, String>> UNDETECTABLE_SOURCES = List.of(
        // YAML without the leading marker, not detected at all
        Tuple.tuple(XContentType.YAML, "a: 1\nb: [x, y]\n"),
        // JSON that starts with a comment, not detected at all
        Tuple.tuple(XContentType.JSON, "/* comment */ {\"a\": 1}"),
        Tuple.tuple(XContentType.JSON, "// comment\n{\"a\": 1}")
    );

    public void testEnsureSourceContentTypeIsDetectable() throws IOException {
        for (Tuple<XContentType, String> source : UNDETECTABLE_SOURCES) {
            DocumentParsingException e = expectThrows(
                DocumentParsingException.class,
                () -> IndexShard.ensureSourceContentTypeIsDetectable(new BytesSource(new BytesArray(source.v2()), source.v1(), true))
            );
            assertThat(e.getMessage(), containsString("[" + source.v1().mediaTypeWithoutParameters() + "] cannot be detected"));
            assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        }
        for (XContentType contentType : XContentType.values()) {
            BytesReference bytes = BytesReference.bytes(
                XContentFactory.contentBuilder(contentType).startObject().field("a", 1).endObject()
            );
            IndexShard.ensureSourceContentTypeIsDetectable(new BytesSource(bytes, contentType, true));
        }
        IndexShard.ensureSourceContentTypeIsDetectable(new BytesSource(new BytesArray("---\na: 1\n"), XContentType.YAML, true));
        // YAML that is also valid JSON is detected as JSON and read back as JSON
        IndexShard.ensureSourceContentTypeIsDetectable(new BytesSource(new BytesArray("{\"a\": 1}"), XContentType.YAML, true));
        IndexShard.ensureSourceContentTypeIsDetectable(new BytesSource(new BytesArray("  \n {\"a\": 1}"), XContentType.JSON, true));
    }

    public void testPrimaryRejectsSourceWithUndetectableContentType() throws IOException {
        IndexShard primary = newStartedShard(true);
        for (Tuple<XContentType, String> source : UNDETECTABLE_SOURCES) {
            Engine.IndexResult result = indexDoc(primary, "1", source.v2(), source.v1(), null);
            assertThat(source.v2(), result.getResultType(), equalTo(Engine.Result.Type.FAILURE));
            assertThat(result.getFailure(), instanceOf(DocumentParsingException.class));
        }
        // a source that does not parse at all gets the parse error, not the content type one
        Engine.IndexResult malformed = indexDoc(primary, "1", "a: [x, y\n", XContentType.YAML, null);
        assertThat(malformed.getResultType(), equalTo(Engine.Result.Type.FAILURE));
        assertThat(malformed.getFailure(), instanceOf(DocumentParsingException.class));
        assertThat(malformed.getFailure().getMessage(), not(containsString("cannot be detected")));
        assertThat(indexDoc(primary, "1", "---\na: 1\n", XContentType.YAML, null).getResultType(), equalTo(Engine.Result.Type.SUCCESS));
        assertDocs(primary, "1");
        closeShards(primary);
    }

    /**
     * A replica applies what its primary accepted, also an operation that an older primary accepted before the check existed.
     * Failing it there would fail the replica.
     */
    public void testReplicaAcceptsSourceWithUndetectableContentType() throws IOException {
        IndexShard replica = newStartedShard(false);
        // a replica does not apply dynamic mapping updates, it gets them from the master
        updateMappings(replica, IndexMetadata.builder(replica.indexSettings().getIndexMetadata()).putMapping("""
            {"properties": {"a": {"type": "long"}, "b": {"type": "keyword"}}}""").build());
        for (int i = 0; i < UNDETECTABLE_SOURCES.size(); i++) {
            Tuple<XContentType, String> source = UNDETECTABLE_SOURCES.get(i);
            Engine.IndexResult result = indexDoc(replica, Integer.toString(i), source.v2(), source.v1(), null);
            assertThat(source.v2(), result.getResultType(), equalTo(Engine.Result.Type.SUCCESS));
        }
        closeShards(replica);
    }

    /**
     * Simulated writes call {@link IndexShard#prepareIndex} as the primary, so they also see the rejection. Other origins apply
     * operations that a primary already accepted and do not check.
     */
    public void testPrepareIndexChecksSourceContentTypeOnlyOnPrimary() throws IOException {
        IndexShard shard = newStartedShard(true);
        Tuple<XContentType, String> source = randomFrom(UNDETECTABLE_SOURCES);
        SourceToParse sourceToParse = new SourceToParse("1", new BytesArray(source.v2()), source.v1());
        for (Engine.Operation.Origin origin : Engine.Operation.Origin.values()) {
            if (origin == Engine.Operation.Origin.PRIMARY) {
                expectThrows(DocumentParsingException.class, () -> prepareIndexWithOrigin(shard, sourceToParse, origin));
            } else {
                assertNotNull(prepareIndexWithOrigin(shard, sourceToParse, origin));
            }
        }
        closeShards(shard);
    }

    private static Engine.Index prepareIndexWithOrigin(IndexShard shard, SourceToParse source, Engine.Operation.Origin origin) {
        return IndexShard.prepareIndex(
            shard.mapperService(),
            source,
            origin == Engine.Operation.Origin.PRIMARY ? SequenceNumbers.UNASSIGNED_SEQ_NO : 0,
            1,
            Versions.MATCH_ANY,
            origin == Engine.Operation.Origin.PRIMARY ? VersionType.INTERNAL : null,
            origin,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
            false,
            SequenceNumbers.UNASSIGNED_SEQ_NO,
            0,
            System.nanoTime()
        );
    }
}
