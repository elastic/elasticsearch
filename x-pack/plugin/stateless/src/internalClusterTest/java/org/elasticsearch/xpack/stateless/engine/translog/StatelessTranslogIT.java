/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine.translog;

import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.Build;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthRequest;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService;
import org.elasticsearch.cluster.health.ClusterHealthStatus;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.command.CancelAllocationCommand;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.support.BlobMetadata;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.InputStreamStreamInput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.IndexOperationBatch;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.BufferedChecksumStreamInput;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.cluster.IndicesClusterStateService;
import org.elasticsearch.node.NodeRoleSettings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryPlugin;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryStrategy;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.cluster.coordination.Coordinator.PUBLISH_TIMEOUT_SETTING;
import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_INTERVAL_SETTING;
import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_RETRY_COUNT_SETTING;
import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_TIMEOUT_SETTING;
import static org.elasticsearch.cluster.coordination.LeaderChecker.LEADER_CHECK_INTERVAL_SETTING;
import static org.elasticsearch.index.engine.EngineTestCase.generateNewSeqNo;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.stateless.commits.HollowShardsService.STATELESS_HOLLOW_INDEX_SHARDS_ENABLED;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS;
import static org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicator.FLUSH_INTERVAL_SETTING;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class StatelessTranslogIT extends AbstractStatelessPluginIntegTestCase {

    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), StatelessMockRepositoryPlugin.class);
    }

    public void testTranslogFileHoldDirectoryOfReferencedFiles() throws Exception {
        startMasterOnlyNode();

        String indexNode = startIndexNode(disableIndexingDiskAndMemoryControllersNodeSettings());
        ensureStableCluster(2);

        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(indexName, indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ShardId shardId = new ShardId(resolveIndex(indexName), 0);
        ensureGreen(indexName);

        final int iters = randomIntBetween(1, 10);
        for (int i = 0; i < iters; i++) {
            indexDocs(indexName, randomIntBetween(1, 20));
        }

        var translogReplicator = getTranslogReplicator(indexNode);

        Set<TranslogReplicator.BlobTranslogFile> firstActiveTranslogFiles = translogReplicator.getActiveTranslogFiles();
        int firstFileCount = firstActiveTranslogFiles.size();
        assertThat(firstFileCount, greaterThan(0));

        var indexObjectStoreService = getObjectStoreService(indexNode);
        BlobContainer translogBlobContainer = indexObjectStoreService.getTranslogBlobContainer();
        assertTranslogBlobsExist(firstActiveTranslogFiles, translogBlobContainer);

        final int iters2 = randomIntBetween(1, 10);
        for (int i = 0; i < iters2; i++) {
            indexDocs(indexName, randomIntBetween(1, 20));
        }

        Set<TranslogReplicator.BlobTranslogFile> secondActiveTranslogFiles = translogReplicator.getActiveTranslogFiles();
        assertThat(secondActiveTranslogFiles.size(), greaterThan(firstFileCount));
        assertTranslogBlobsExist(secondActiveTranslogFiles, translogBlobContainer);

        List<BlobMetadata> blobs = translogBlobContainer.listBlobs(operationPurpose)
            .entrySet()
            .stream()
            .sorted(Map.Entry.comparingByKey())
            .map(Map.Entry::getValue)
            .toList();

        assertDirectoryConsistency(blobs, translogBlobContainer, shardId);
    }

    public void testTranslogFileHoldDirectoryForIdleShards() throws Exception {
        startMasterOnlyNode();

        String indexNode = startIndexNode(disableIndexingDiskAndMemoryControllersNodeSettings());
        ensureStableCluster(2);

        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            indexName,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1L)).build()
        );
        final String idleIndex = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            idleIndex,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1L)).build()
        );
        ShardId shardId = new ShardId(resolveIndex(indexName), 0);
        ShardId idleShardId = new ShardId(resolveIndex(idleIndex), 0);

        ensureGreen(indexName, idleIndex);

        final int iters = randomIntBetween(1, 10);
        for (int i = 0; i < iters; i++) {
            indexDocs(indexName, randomIntBetween(1, 20));
            indexDocs(idleIndex, randomIntBetween(1, 20));
        }

        var translogReplicator = getTranslogReplicator(indexNode);

        Set<TranslogReplicator.BlobTranslogFile> firstActiveTranslogFiles = translogReplicator.getActiveTranslogFiles();
        int firstFileCount = firstActiveTranslogFiles.size();
        long maxUploadedFileAfterFirstIndex = translogReplicator.getMaxUploadedFile();
        assertThat(firstFileCount, greaterThan(0));

        var indexObjectStoreService = getObjectStoreService(indexNode);
        BlobContainer translogBlobContainer = indexObjectStoreService.getTranslogBlobContainer();
        assertTranslogBlobsExist(firstActiveTranslogFiles, translogBlobContainer);

        final int iters2 = randomIntBetween(1, 10);
        for (int i = 0; i < iters2; i++) {
            indexDocs(indexName, randomIntBetween(1, 20));
        }

        Set<TranslogReplicator.BlobTranslogFile> secondActiveTranslogFiles = translogReplicator.getActiveTranslogFiles();
        assertThat(secondActiveTranslogFiles.size(), greaterThan(firstFileCount));
        assertTranslogBlobsExist(secondActiveTranslogFiles, translogBlobContainer);

        List<BlobMetadata> blobs = translogBlobContainer.listBlobs(operationPurpose)
            .entrySet()
            .stream()
            .sorted(Map.Entry.comparingByKey())
            .map(Map.Entry::getValue)
            .toList();

        assertDirectoryConsistency(blobs, translogBlobContainer, shardId);
        assertDirectoryConsistency(blobs, translogBlobContainer, idleShardId);
        BlobMetadata lastBlob = blobs.get(blobs.size() - 1);
        try (StreamInput streamInput = new InputStreamStreamInput(translogBlobContainer.readBlob(operationPurpose, lastBlob.name()))) {
            long generation = Long.parseLong(lastBlob.name());
            CompoundTranslogHeader header = CompoundTranslogHeader.readFromStore(lastBlob.name(), streamInput);
            TranslogMetadata metadata = header.metadata().get(idleShardId);
            long maxReferenced = Arrays.stream(metadata.directory().referencedTranslogFileOffsets())
                .mapToLong(r -> generation - r)
                .max()
                .getAsLong();
            assertThat(maxReferenced, lessThanOrEqualTo(maxUploadedFileAfterFirstIndex));
        }
    }

    public void testTranslogFileHoldDirectoryReflectsWhenFilesPruned() throws Exception {
        startMasterOnlyNode();

        String indexNode = startIndexNode(
            Settings.builder()
                .put(
                    StatelessClusterConsistencyService.DELAYED_CLUSTER_CONSISTENCY_INTERVAL_SETTING.getKey(),
                    TimeValue.timeValueMillis(200)
                )
                .put(disableIndexingDiskAndMemoryControllersNodeSettings())
                .build()
        );
        ensureStableCluster(2);

        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(indexName, indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ShardId shardId = new ShardId(resolveIndex(indexName), 0);
        ensureGreen(indexName);

        final int iters = randomIntBetween(1, 10);
        for (int i = 0; i < iters; i++) {
            indexDocs(indexName, randomIntBetween(1, 20));
        }

        var translogReplicator = getTranslogReplicator(indexNode);

        Set<TranslogReplicator.BlobTranslogFile> firstActiveTranslogFiles = translogReplicator.getActiveTranslogFiles();
        int firstFileCount = firstActiveTranslogFiles.size();
        assertThat(firstFileCount, greaterThan(0));

        var indexObjectStoreService = getObjectStoreService(indexNode);
        BlobContainer translogBlobContainer = indexObjectStoreService.getTranslogBlobContainer();
        assertTranslogBlobsExist(firstActiveTranslogFiles, translogBlobContainer);

        flush(indexName);

        assertBusy(() -> assertThat(translogReplicator.getActiveTranslogFiles().size(), equalTo(0)));
        assertBusy(() -> assertTrue(translogBlobContainer.listBlobs(operationPurpose).isEmpty()));

        long minReferencedFile = translogReplicator.getMaxUploadedFile() + 1;
        indexDocs(indexName, randomIntBetween(1, 20));
        long maxUploadedFile = translogReplicator.getMaxUploadedFile();

        final int iters2 = randomIntBetween(1, 10);
        for (int i = 0; i < iters2; i++) {
            indexDocs(indexName, randomIntBetween(1, 20));
        }

        Set<TranslogReplicator.BlobTranslogFile> secondActiveTranslogFiles = translogReplicator.getActiveTranslogFiles();
        assertThat(translogReplicator.getMaxUploadedFile(), greaterThan(maxUploadedFile));
        assertTranslogBlobsExist(secondActiveTranslogFiles, translogBlobContainer);

        List<BlobMetadata> blobs = translogBlobContainer.listBlobs(operationPurpose)
            .entrySet()
            .stream()
            .sorted(Map.Entry.comparingByKey())
            .map(Map.Entry::getValue)
            .toList();

        assertDirectoryConsistency(blobs, translogBlobContainer, shardId);
        BlobMetadata lastBlob = blobs.get(blobs.size() - 1);
        try (StreamInput streamInput = new InputStreamStreamInput(translogBlobContainer.readBlob(operationPurpose, lastBlob.name()))) {
            long generation = Long.parseLong(lastBlob.name());
            CompoundTranslogHeader header = CompoundTranslogHeader.readFromStore(lastBlob.name(), streamInput);
            TranslogMetadata metadata = header.metadata().get(shardId);
            long minReferenced = Arrays.stream(metadata.directory().referencedTranslogFileOffsets())
                .mapToLong(r -> generation - r)
                .min()
                .getAsLong();
            assertThat(minReferenced, equalTo(minReferencedFile));
        }
    }

    public void testTranslogWillRecoveryAllFilesIfShardMissingDirectory() {
        startMasterOnlyNode();
        startSearchNode();
        String indexNode = startIndexNode(disableIndexingDiskAndMemoryControllersNodeSettings());
        ensureStableCluster(3);

        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        final String secondIndex = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            secondIndex,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build()
        );

        ensureGreen(indexName);

        final int docs = randomIntBetween(1, 10);
        indexDocs(indexName, docs);
        indexDocs(secondIndex, docs);

        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", indexNode), indexName);
        findIndexShard(resolveIndex(indexName), 0).failShard("broken", new Exception("boom"));

        indexDocs(secondIndex, docs);

        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", ""), indexName);

        ensureGreen(indexName);

        refresh(indexName);
        assertResponse(prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) docs));
        });
    }

    /// A shard copy that is closed and recreated on the same node (same node ephemeral id) recovers its operations from
    /// the translog files of that node. The new copy registers with the node's [TranslogReplicator] as soon as it is
    /// created, so any translog file the node uploads before the recovery lists the translog files contains an entry for
    /// the new copy with an empty directory. The recovery should still replay the operations written by the previous copy.
    public void testTranslogRecoveryOnSameNodeAfterShardFailureWhileOtherShardIsIndexing() {
        startMasterOnlyNode();
        final String indexNode = startIndexNode(
            Settings.builder()
                .put(disableIndexingDiskAndMemoryControllersNodeSettings())
                .put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK)
                .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
                .build()
        );
        ensureStableCluster(2);

        final String indexName = randomIndexName();
        final String otherIndexName = randomIndexName();
        final Settings indexSettings = indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
            .build();
        createIndex(indexName, indexSettings);
        createIndex(otherIndexName, indexSettings);
        ensureGreen(indexName, otherIndexName);

        // Not flushed: these operations are only durable in the translog files of the index node
        final int docs = randomIntBetween(1, 10);
        indexDocs(indexName, docs);

        final var translogListingStarted = new CountDownLatch(1);
        final var releaseTranslogListing = new CountDownLatch(1);
        final var blockTranslogListing = new AtomicBoolean(true);
        setNodeRepositoryStrategy(indexNode, new StatelessMockRepositoryStrategy() {
            @Override
            public Map<String, BlobMetadata> blobContainerListBlobs(
                CheckedSupplier<Map<String, BlobMetadata>, IOException> originalSupplier,
                OperationPurpose purpose
            ) throws IOException {
                if (purpose == OperationPurpose.TRANSLOG && blockTranslogListing.compareAndSet(true, false)) {
                    translogListingStarted.countDown();
                    safeAwait(releaseTranslogListing);
                }
                return originalSupplier.get();
            }
        });
        try {
            // The single index node gets the shard back, and the new copy recovers from the existing translog files with
            // the same node ephemeral id
            findIndexShard(resolveIndex(indexName), 0).failShard("broken", new Exception("boom"));
            safeAwait(translogListingStarted);

            // The new copy is registered but has not listed the translog files yet. Upload a translog file containing
            // its empty entry
            indexDocs(otherIndexName, randomIntBetween(1, 10));
        } finally {
            releaseTranslogListing.countDown();
            setNodeRepositoryStrategy(indexNode, StatelessMockRepositoryStrategy.DEFAULT);
        }

        ensureGreen(indexName);
        final var seqNoStats = findIndexShard(resolveIndex(indexName), 0).seqNoStats();
        assertThat(seqNoStats.getMaxSeqNo(), equalTo((long) docs - 1));
        assertThat(seqNoStats.getLocalCheckpoint(), equalTo((long) docs - 1));
    }

    public void testTranslogReplicatorReaderEmitsMetrics() throws Exception {
        startMasterOnlyNode();
        var indexNode = startIndexNode(
            Settings.builder()
                .put(STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), Integer.MAX_VALUE)
                .put(disableIndexingDiskAndMemoryControllersNodeSettings())
                .build()
        );
        ensureStableCluster(2);

        var indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            indexName,
            indexSettings(1, 0).put(IndexSettings.INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING.getKey(), ByteSizeValue.ofGb(1L))
                .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
                .build()
        );

        var docsBatchOne = randomIntBetween(1, 10);
        var docsBatchTwo = randomIntBetween(1, 10);
        var docsBatchThree = randomIntBetween(1, 10);

        indexDocs(indexName, docsBatchOne);
        indexDocs(indexName, docsBatchTwo);

        // delete a random document to have `index` and `delete` operations be present in translog
        var response = indexDocs(indexName, docsBatchThree);
        var docIdToDelete = randomFrom(Arrays.stream(response.getItems()).map(BulkItemResponse::getId).toList());
        client().prepareDelete(indexName, docIdToDelete).get();

        ensureGreen(indexName);

        // resolve shard id
        var shardId = findIndexShard(indexName).shardId();

        var indexObjectStoreService = getObjectStoreService(indexNode);

        var recordingMeterRegistry = new RecordingMeterRegistry();
        try (
            var reader = new TranslogReplicatorReader(
                indexObjectStoreService.getTranslogBlobContainer(),
                shardId,
                0,
                Long.MAX_VALUE,
                0,
                () -> false,
                new TranslogRecoveryMetrics(recordingMeterRegistry)
            )
        ) {
            // read all translog operations
            Translog.Operation next = reader.next();
            while (next != null) {
                next = reader.next();
            }
        }

        BiFunction<InstrumentType, String, List<Measurement>> collectedMetrics = recordingMeterRegistry.getRecorder()::getMeasurements;

        assertAndGetSingleRecordedMetric(
            collectedMetrics,
            InstrumentType.LONG_HISTOGRAM,
            TranslogRecoveryMetrics.TRANSLOG_REPLAY_TIME_METRIC
        );

        var translogFilesTotalCounters = assertAndGetRecordedMetrics(
            collectedMetrics,
            InstrumentType.LONG_COUNTER,
            TranslogRecoveryMetrics.TRANSLOG_FILES_TOTAL_METRIC,
            "translog_blob_type",
            "referenced"
        );
        assertThat(translogFilesTotalCounters.size(), equalTo(1));
        var translogFilesTotalCounter = translogFilesTotalCounters.get(0);
        // translog file is created based on time interval or size interval being exhausted, so it could be 1,2,3 or more
        // main concern of this test is fact of emitting metrics
        assertThat(translogFilesTotalCounter.getLong(), greaterThanOrEqualTo(1L));

        var translogFilesSizeCounters = assertAndGetRecordedMetrics(
            collectedMetrics,
            InstrumentType.LONG_COUNTER,
            TranslogRecoveryMetrics.TRANSLOG_FILES_SIZE_METRIC,
            "translog_blob_type",
            "referenced"
        );
        assertThat(translogFilesSizeCounters.size(), equalTo(1));
        var translogFilesSizeCounter = translogFilesTotalCounters.get(0);
        assertThat(translogFilesSizeCounter.getLong(), greaterThan(0L));

        assertAndGetSingleRecordedMetric(
            collectedMetrics,
            InstrumentType.LONG_HISTOGRAM,
            TranslogRecoveryMetrics.TRANSLOG_FILES_NETWORK_TIME_METRIC
        );

        var translogIndexOperationsCounters = assertAndGetRecordedMetrics(
            collectedMetrics,
            InstrumentType.LONG_COUNTER,
            TranslogRecoveryMetrics.TRANSLOG_OPERATIONS_TOTAL_METRIC,
            "translog_op_type",
            "index"
        );
        assertThat(translogIndexOperationsCounters.size(), equalTo(1));
        var translogIndexOperationsCounter = translogIndexOperationsCounters.get(0);
        assertThat(translogIndexOperationsCounter.getLong(), equalTo((long) docsBatchOne + docsBatchTwo + docsBatchThree));

        var translogDeleteOperationsCounters = assertAndGetRecordedMetrics(
            collectedMetrics,
            InstrumentType.LONG_COUNTER,
            TranslogRecoveryMetrics.TRANSLOG_OPERATIONS_TOTAL_METRIC,
            "translog_op_type",
            "delete"
        );
        assertThat(translogDeleteOperationsCounters.size(), equalTo(1));
        var translogDeleteOperationsCounter = translogDeleteOperationsCounters.get(0);
        assertThat(translogDeleteOperationsCounter.getLong(), equalTo(1L));

        var translogNoopOperationsCounters = assertAndGetRecordedMetrics(
            collectedMetrics,
            InstrumentType.LONG_COUNTER,
            TranslogRecoveryMetrics.TRANSLOG_OPERATIONS_TOTAL_METRIC,
            "translog_op_type",
            "noop"
        );
        assertThat(translogNoopOperationsCounters.size(), equalTo(1));
        var translogNoopOperationsCounter = translogNoopOperationsCounters.get(0);
        assertThat(translogNoopOperationsCounter.getLong(), equalTo(0L));

        var translogOperationsSizeInBytes = assertAndGetSingleRecordedMetric(
            collectedMetrics,
            InstrumentType.LONG_COUNTER,
            TranslogRecoveryMetrics.TRANSLOG_OPERATIONS_SIZE_METRIC
        );
        assertThat(translogOperationsSizeInBytes.getLong(), greaterThan(0L));
    }

    private static Measurement assertAndGetSingleRecordedMetric(
        BiFunction<InstrumentType, String, List<Measurement>> metricGetter,
        InstrumentType type,
        String name
    ) {
        final List<Measurement> measurements = metricGetter.apply(type, name);
        assertFalse("Metric " + name + "is not recorded", measurements.isEmpty());
        assertThat(measurements.size(), equalTo(1));
        return measurements.get(0);
    }

    private static List<Measurement> assertAndGetRecordedMetrics(
        BiFunction<InstrumentType, String, List<Measurement>> metricGetter,
        InstrumentType type,
        String name,
        String attributeName,
        String attributeValue
    ) {
        final List<Measurement> measurements = metricGetter.apply(type, name);
        assertFalse("Metric " + name + "is not recorded", measurements.isEmpty());
        return measurements.stream().filter(m -> m.attributes().get(attributeName).equals(attributeValue)).collect(Collectors.toList());
    }

    public void testTranslogStressRecoveryTest() throws Exception {
        Settings isolatedNodeSettings = addIsolatedNodeSettings(Settings.builder()).build();
        runStressTest(
            4,
            isolatedNodeSettings,
            Failures.RESTART,
            Failures.REPLACE_FAILED_NODE,
            Failures.LOCAL_FAIL_SHARD,
            Failures.ISOLATED_INDEXING_NODE
        );
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicator:debug,"
            + "org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicatorReader:debug",
        reason = "to ensure we translog events on DEBUG level"
    )
    public void testTranslogRestartOnlyStressRecoveryTest() throws Exception {
        // Restarts take the longest so lower failure count
        runStressTest(2, Failures.RESTART);
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicator:debug,"
            + "org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicatorReader:debug",
        reason = "to ensure we translog events on DEBUG level"
    )
    public void testTranslogReplaceOnlyStressRecoveryTest() throws Exception {
        // Stop/Start take the longest so lower failure count
        runStressTest(2, Failures.REPLACE_FAILED_NODE);
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicator:debug,"
            + "org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicatorReader:debug",
        reason = "to ensure we translog events on DEBUG level"
    )
    public void testTranslogLocalFailureOnlyStressRecoveryTest() throws Exception {
        runStressTest(3, Failures.LOCAL_FAIL_SHARD);
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicator:debug,"
            + "org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicatorReader:debug",
        reason = "to ensure we translog events on DEBUG level"
    )
    public void testTranslogMasterFailureOnlyStressRecoveryTest() throws Exception {
        Settings heartbeatSettings = Settings.builder()
            .put(StoreHeartbeatService.HEARTBEAT_FREQUENCY.getKey(), TimeValue.timeValueSeconds(1))
            .put(StoreHeartbeatService.MAX_MISSED_HEARTBEATS.getKey(), 1)
            .build();
        runStressTest(2, heartbeatSettings, Failures.MASTER_FAIL);
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicator:debug,"
            + "org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicatorReader:debug",
        reason = "to ensure we translog events on DEBUG level"
    )
    public void testTranslogIsolatedNodeOnlyStressRecoveryTest() throws Exception {
        Settings isolatedNodeSettings = addIsolatedNodeSettings(Settings.builder()).build();
        runStressTest(2, isolatedNodeSettings, Failures.ISOLATED_INDEXING_NODE);
    }

    private static Settings.Builder addIsolatedNodeSettings(Settings.Builder builder) {
        return builder.put(LEADER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
            .put(FOLLOWER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
            .put(FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), "1")
            .put(FOLLOWER_CHECK_TIMEOUT_SETTING.getKey(), "500ms")
            .put(PUBLISH_TIMEOUT_SETTING.getKey(), "1s");
    }

    /**
     * Recovery fills sequence-number gaps while holding an ensure-open reference across the remote translog sync. If the primary term
     * advances before that upload is validated, the sync can no longer succeed, and the shard must still finish closing.
     *
     * @see <a href="https://github.com/elastic/elasticsearch/issues/163242">#163242</a>.
     */
    public void testShardClosesWhenPrimaryTermAdvancesDuringRecoveryTranslogSync() throws Exception {
        final var extraNodeSettings = Settings.builder()
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK)
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            .build();
        final var nodeA = startMasterAndIndexNode(extraNodeSettings);
        final var nodeB = startMasterAndIndexNode(extraNodeSettings);
        ensureStableCluster(2);

        final var indexName = randomIndexName();
        createIndex(
            indexName,
            indexSettings(1, 0).put("index.routing.allocation.include._name", nodeA)
                .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
                .build()
        );
        indexDocs(indexName, 1);
        flush(indexName);
        ensureGreen(indexName);

        // Persist a sequence-number gap. A non-forced flush skips the commit when Lucene has nothing new to write, and closing the index
        // rejects the gap, so force a commit and then fail the shard. Recovery has to write no-ops and sync them remotely while it still
        // holds an ensure-open reference.
        final var index = resolveIndex(indexName);
        final var primary = findIndexShard(index, 0, nodeA);
        primary.withEngine(engine -> {
            generateNewSeqNo(engine);
            return null;
        });
        assertThat(primary.seqNoStats().getMaxSeqNo(), greaterThan(primary.seqNoStats().getLocalCheckpoint()));
        assertNoFailures(indicesAdmin().prepareFlush(indexName).setForce(true).get());

        final var uploadBarrier = new CyclicBarrier(2);
        setNodeRepositoryStrategy(nodeA, new StatelessMockRepositoryStrategy() {
            @Override
            public void blobContainerWriteBlob(
                CheckedRunnable<IOException> originalRunnable,
                OperationPurpose purpose,
                String blobName,
                BytesReference bytes,
                boolean failIfAlreadyExists
            ) throws IOException {
                if (purpose == OperationPurpose.TRANSLOG) {
                    safeAwait(uploadBarrier);
                    safeAwait(uploadBarrier);
                }
                originalRunnable.run();
            }
        });
        try {
            primary.failShard("recover with a sequence-number gap", new Exception("boom"));
            safeAwait(uploadBarrier);

            final var nodeAClusterService = internalCluster().getInstance(ClusterService.class, nodeA);
            final long termDuringRecovery = nodeAClusterService.state().metadata().indexMetadata(index).primaryTerm(0);
            // An initializing primary is not relocated by an allocation filter alone. Cancel it after pinning the index to node B so a
            // new primary is initialized there, which advances the primary term and removes the recovering shard from node A.
            updateIndexSettings(Settings.builder().put("index.routing.allocation.include._name", nodeB), indexName);
            ClusterRerouteUtils.reroute(client(), new CancelAllocationCommand(indexName, 0, nodeA, true));
            safeAwait(
                ClusterServiceUtils.addTemporaryStateListener(
                    nodeAClusterService,
                    cs -> cs.metadata().indexMetadata(index).primaryTerm(0) > termDuringRecovery
                )
            );

            final var shardClosed = new CountDownLatch(1);
            internalCluster().getInstance(IndicesClusterStateService.class, nodeA).onClusterStateShardsClosed(shardClosed::countDown);
            assertFalse("shard close finished while its recovery translog sync was still blocked", shardClosed.await(2, TimeUnit.SECONDS));

            safeAwait(uploadBarrier);
            safeAwait(shardClosed);
            ensureGreen(indexName);
        } finally {
            setNodeRepositoryStrategy(nodeA, StatelessMockRepositoryStrategy.DEFAULT);
        }
    }

    private void runStressTest(int failureCount, Failures... failureTypes) throws Exception {
        runStressTest(failureCount, Settings.EMPTY, failureTypes);
    }

    private void runStressTest(int failureCount, Settings additionalSettings, Failures... failureTypes) throws Exception {
        TimeValue flushInterval = TimeValue.timeValueMillis(rarely() ? 200 : randomLongBetween(25, 100));
        logger.info("running test with translog flush interval {}", flushInterval);
        Settings settings = Settings.builder().put(additionalSettings).put(FLUSH_INTERVAL_SETTING.getKey(), flushInterval).build();

        startIndexingAndMasterNode(settings);
        startIndexingAndMasterNode(settings);
        startIndexingAndMasterNode(settings);
        startSearchNode(settings);
        ensureStableCluster(4);

        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(indexName, indexSettings(4, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);

        AtomicLong minExpectedDocs = new AtomicLong();

        ArrayList<CountDownLatch> failureLatches = new ArrayList<>(failureCount);
        int reqN = 0;
        for (int i = 0; i < failureCount; i++) {
            int failThreshold = randomIntBetween(30, 60);
            failureLatches.add(new CountDownLatch(reqN + failThreshold));
            reqN += failThreshold;
        }
        reqN += randomIntBetween(30, 60);

        ExecutorService executorService = Executors.newFixedThreadPool(4);
        CountDownLatch allReqLatch = new CountDownLatch(reqN);
        Set<String> successes = ConcurrentCollections.newConcurrentSet();
        Set<String> failures = ConcurrentCollections.newConcurrentSet();

        logger.info("running test with {} requests", reqN);

        for (int n = 0; n < reqN; ++n) {
            executorService.execute(() -> {
                TimeValue bulkRequestTimeout = BulkShardRequest.DEFAULT_TIMEOUT;
                try {
                    var bulkRequest = client().prepareBulk();
                    // Occasionally set timeout to avoid retries
                    if (randomBoolean() && randomBoolean()) {
                        TimeValue timeout = TimeValue.timeValueMillis(100);
                        bulkRequest.setTimeout(timeout);
                        bulkRequestTimeout = timeout;
                    }
                    int numDocs = randomIntBetween(10, 50);
                    for (int i = 0; i < numDocs; i++) {
                        bulkRequest.add(new IndexRequest(indexName).source("field", randomUnicodeOfCodepointLengthBetween(1, 25)));
                    }
                    var bulkResponse = bulkRequest.get();

                    Arrays.stream(bulkResponse.getItems()).forEach(bulkItemResponse -> {
                        if (bulkItemResponse.isFailed()) {
                            failures.add(bulkItemResponse.getId());
                        } else {
                            minExpectedDocs.incrementAndGet();
                            successes.add(bulkItemResponse.getId());
                        }
                    });

                    // Flush approximately every 32 requests
                    if (randomBoolean() && randomBoolean() && randomBoolean() && randomBoolean() && randomBoolean()) {
                        // Do not use the test flush() helper method as it can trigger an assertion if a flush fails due to a node restart.
                        indicesAdmin().prepareFlush(indexName).get();
                    }
                } catch (Exception e) {
                    logger.warn(Strings.format("exception on indexing thread [bulk request timeout=%s]", bulkRequestTimeout), e);
                } finally {
                    failureLatches.forEach(CountDownLatch::countDown);
                    allReqLatch.countDown();
                }
            });
        }

        try {
            for (CountDownLatch latch : failureLatches) {
                safeAwait(latch);
                induceFailures(settings, indexName, failureTypes);
            }

            safeAwait(allReqLatch, TimeValue.timeValueSeconds(60));

            refresh(indexName);

            SearchResponse response = prepareSearch(indexName).setQuery(QueryBuilders.idsQuery().addIds(failures.toArray(new String[0])))
                .get();
            long failureHits = response.getHits().getTotalHits().value();
            response.decRef();
            logger.info(
                "Found ["
                    + failureHits
                    + "] hits matching failure ids. This is not an error condition as docs can be accepted by the system and still be "
                    + "indicated as failed to the client."
            );

            assertResponse(prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()), searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getTotalHits().value(), greaterThanOrEqualTo(minExpectedDocs.get()));
            });

            assertResponse(
                prepareSearch(indexName).setQuery(QueryBuilders.idsQuery().addIds(successes.toArray(new String[0]))),
                searchResponse -> {
                    assertNoFailures(searchResponse);
                    assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) successes.size()));
                }
            );
        } finally {
            long outstandingRequests = allReqLatch.getCount();
            if (outstandingRequests > 0) {
                logger.warn("test finished with {} outstanding requests", outstandingRequests);
            }

            executorService.shutdown();
            executorService.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    private enum Failures {
        RESTART,
        REPLACE_FAILED_NODE,
        LOCAL_FAIL_SHARD,
        REMOTE_FAIL_SHARD,
        MASTER_FAIL,
        ISOLATED_INDEXING_NODE
    }

    private void induceFailures(Settings settings, String indexName, Failures... failureTypes) throws Exception {
        Failures failure = randomFrom(failureTypes);
        logger.info("inducing failure of type: {}", failure.name());
        switch (failure) {
            case RESTART -> {
                String nodeToRestart = nonMasterIndexingNode();
                internalCluster().restartNode(nodeToRestart);
                ensureStableCluster(4);
            }
            case REPLACE_FAILED_NODE -> {
                String nodeToRestart = nonMasterIndexingNode();
                internalCluster().stopNode(nodeToRestart);
                startIndexingAndMasterNode(settings);
                ensureStableCluster(4);
            }
            case LOCAL_FAIL_SHARD -> {
                IndexShard indexShard = findIndexShard(resolveIndex(indexName), randomFrom(0, 1, 2, 3));
                logger.info("inducing local fail for shard: {}", indexShard);
                try {
                    indexShard.failShard("broken", new Exception("boom local"));
                    logger.info("successfully induced shard {} to fail locally", indexShard);
                } catch (AlreadyClosedException e) {
                    // shards might sometimes be in the process of relocating due to rebalancing caused by other induced failures,
                    // such as {@link ISOLATED_INDEXING_NODE}
                    logger.info(() -> Strings.format("shard engine {} already closed, ignoring", indexShard), e);
                }
            }
            case REMOTE_FAIL_SHARD -> {
                IndexShard indexShard = findIndexShard(resolveIndex(indexName), randomFrom(0, 1, 2, 3));
                ShardStateAction shardStateAction = internalCluster().getInstance(
                    ShardStateAction.class,
                    internalCluster().getRandomNodeName()
                );
                ShardRouting shardRouting = indexShard.routingEntry();
                PlainActionFuture<Void> listener = new PlainActionFuture<>();
                shardStateAction.remoteShardFailed(
                    indexShard.shardId(),
                    shardRouting.allocationId().getId(),
                    indexShard.getOperationPrimaryTerm(),
                    true,
                    "broken",
                    new Exception("boom remote"),
                    listener
                );
                listener.actionGet();
            }
            case MASTER_FAIL -> {
                internalCluster().stopCurrentMasterNode();
                startIndexingAndMasterNode(settings);
                ensureStableCluster(4);
            }
            case ISOLATED_INDEXING_NODE -> {
                String isolatedNode = nonMasterIndexingNode();
                String masterName = internalCluster().getMasterName();
                final MockTransportService nodeATransportService = MockTransportService.getInstance(isolatedNode);
                final MockTransportService masterTransportService = MockTransportService.getInstance(masterName);
                try {
                    PlainActionFuture<Void> removedNode = new PlainActionFuture<>();

                    final ClusterService masterClusterService = internalCluster().getCurrentMasterNodeInstance(ClusterService.class);
                    masterClusterService.addListener(clusterChangedEvent -> {
                        if (removedNode.isDone() == false
                            && clusterChangedEvent.nodesDelta().removedNodes().stream().anyMatch(d -> d.getName().equals(isolatedNode))) {
                            removedNode.onResponse(null);
                        }
                    });
                    masterTransportService.addUnresponsiveRule(nodeATransportService);
                    removedNode.actionGet();
                    ClusterHealthRequest healthRequest = new ClusterHealthRequest(TEST_REQUEST_TIMEOUT, indexName).timeout(
                        TEST_REQUEST_TIMEOUT
                    )
                        .waitForStatus(ClusterHealthStatus.YELLOW)
                        .waitForEvents(Priority.LANGUID)
                        .waitForNoRelocatingShards(true)
                        .waitForNoInitializingShards(true)
                        .waitForNodes(Integer.toString(3));

                    client(masterName).admin().cluster().health(healthRequest).actionGet();
                } finally {
                    masterTransportService.clearAllRules();
                }
            }
        }
        ensureGreenAndNoInitializingShards(indexName);
    }

    public void testBatchBulkReplicatedToObjectStoreAsBatchRecord() throws Exception {
        assumeTrue("batch indexing requires snapshot builds", Build.current().isSnapshot());
        startMasterOnlyNode(batchIndexingNodeSettings());
        String indexNode = startIndexNode(
            Settings.builder().put(disableIndexingDiskAndMemoryControllersNodeSettings()).put(batchIndexingNodeSettings()).build()
        );
        ensureStableCluster(2);

        String indexName = createBatchIndex();
        ShardId shardId = new ShardId(resolveIndex(indexName), 0);

        int docCount = randomIntBetween(2, 50);
        BulkResponse bulkResponse = batchIndexDocs(indexName, docCount);
        assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());

        // The bulk ACK implies the translog blob upload completed, so the uploaded records are inspectable immediately.
        assertThat(countBatchRecordsInObjectStore(indexNode, shardId), greaterThan(0L));
    }

    public void testBatchTranslogRecoveredAfterIndexNodeRestart() throws Exception {
        assumeTrue("batch indexing requires snapshot builds", Build.current().isSnapshot());
        startMasterOnlyNode(batchIndexingNodeSettings());
        String indexNode = startIndexNode(
            Settings.builder().put(disableIndexingDiskAndMemoryControllersNodeSettings()).put(batchIndexingNodeSettings()).build()
        );
        ensureStableCluster(2);

        String indexName = createBatchIndex();
        ShardId shardId = new ShardId(resolveIndex(indexName), 0);

        int docCount = randomIntBetween(2, 50);
        BulkResponse bulkResponse = batchIndexDocs(indexName, docCount);
        assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
        assertThat(countBatchRecordsInObjectStore(indexNode, shardId), greaterThan(0L));

        // Directory accounting (estimatedOperationsToRecover, referenced files) must hold with logical op counts of batches.
        BlobContainer translogBlobContainer = getObjectStoreService(indexNode).getTranslogBlobContainer();
        List<BlobMetadata> blobs = translogBlobContainer.listBlobs(operationPurpose)
            .entrySet()
            .stream()
            .sorted(Map.Entry.comparingByKey())
            .map(Map.Entry::getValue)
            .toList();
        assertDirectoryConsistency(blobs, translogBlobContainer, shardId);

        internalCluster().restartNode(indexNode);
        ensureGreen(indexName);

        assertBatchDocCount(indexName, docCount);
    }

    public void testBatchTranslogWithFailedItemRecoveredAfterRestart() throws Exception {
        assumeTrue("batch indexing requires snapshot builds", Build.current().isSnapshot());
        startMasterOnlyNode(batchIndexingNodeSettings());
        String indexNode = startIndexNode(
            Settings.builder().put(disableIndexingDiskAndMemoryControllersNodeSettings()).put(batchIndexingNodeSettings()).build()
        );
        ensureStableCluster(2);

        String indexName = createBatchIndex();
        ShardId shardId = new ShardId(resolveIndex(indexName), 0);

        int docCount = randomIntBetween(2, 20);
        var bulkRequest = client().prepareBulk();
        for (int i = 0; i < docCount; i++) {
            bulkRequest.add(
                new IndexRequest(indexName).id("doc-" + i).create(true).source(XContentType.JSON, "name", "name-" + i, "value", (long) i)
            );
        }
        // duplicate CREATE of an id earlier in the same bulk: fails with a version conflict but keeps the bulk batched
        bulkRequest.add(new IndexRequest(indexName).id("doc-0").create(true).source(XContentType.JSON, "name", "dup", "value", -1L));
        BulkResponse bulkResponse = bulkRequest.get();

        assertTrue("expected the duplicate create to fail", bulkResponse.hasFailures());
        assertThat(Arrays.stream(bulkResponse.getItems()).filter(BulkItemResponse::isFailed).count(), equalTo(1L));
        assertThat(countBatchRecordsInObjectStore(indexNode, shardId), greaterThan(0L));

        internalCluster().restartNode(indexNode);
        ensureGreen(indexName);

        assertBatchDocCount(indexName, docCount);
    }

    /**
     * Verifies via primary doc stats that recovery repopulated the engine with exactly the expected documents.
     */
    private void assertBatchDocCount(String indexName, int docCount) {
        refresh(indexName);
        assertThat(
            indicesAdmin().prepareStats(indexName).setDocs(true).get().getPrimaries().getDocs().getCount(),
            equalTo((long) docCount)
        );
    }

    private static Settings batchIndexingNodeSettings() {
        return Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true).build();
    }

    private String createBatchIndex() {
        String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        indicesAdmin().prepareCreate(indexName)
            .setSettings(
                // The columnar batch path requires a strict-columnar index mode (see FieldMapper#supportsColumnarParse);
                // COLUMNAR defaults to synthetic source.
                indexSettings(1, 0).put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                    .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
            )
            .setMapping("""
                {"dynamic":"strict","properties":{"name":{"type":"keyword"},"value":{"type":"long"}}}
                """)
            .get();
        ensureGreen(indexName);
        return indexName;
    }

    private BulkResponse batchIndexDocs(String indexName, int docCount) {
        var bulkRequest = client().prepareBulk();
        for (int i = 0; i < docCount; i++) {
            bulkRequest.add(new IndexRequest(indexName).id("doc-" + i).source(XContentType.JSON, "name", "name-" + i, "value", (long) i));
        }
        return bulkRequest.get();
    }

    /**
     * Scans every compound translog blob region belonging to the given shard and counts native
     * {@link IndexOperationBatch.TranslogRecord} records.
     */
    private long countBatchRecordsInObjectStore(String nodeName, ShardId shardId) throws IOException {
        BlobContainer container = getObjectStoreService(nodeName).getTranslogBlobContainer();
        long batchRecords = 0;
        for (BlobMetadata blob : container.listBlobs(operationPurpose).values()) {
            try (StreamInput streamInput = new InputStreamStreamInput(container.readBlob(operationPurpose, blob.name()))) {
                CompoundTranslogHeader header = CompoundTranslogHeader.readFromStore(blob.name(), streamInput);
                TranslogMetadata metadata = header.metadata().get(shardId);
                if (metadata == null || metadata.size() == 0) {
                    continue;
                }
                streamInput.skipNBytes(metadata.offset());
                BytesReference region = streamInput.readBytesReference((int) metadata.size());
                try (var checksumInput = new BufferedChecksumStreamInput(region.streamInput(), "batch record scan")) {
                    while (checksumInput.available() > 0) {
                        if (Translog.readRecord(checksumInput) instanceof IndexOperationBatch.TranslogRecord) {
                            batchRecords++;
                        }
                    }
                }
            }
        }
        return batchRecords;
    }

    private static String nonMasterIndexingNode() {
        String masterName = internalCluster().getMasterName();
        return Stream.generate(() -> internalCluster().getNodeNameThat(settings -> {
            List<DiscoveryNodeRole> discoveryNodeRoles = NodeRoleSettings.NODE_ROLES_SETTING.get(settings);
            return discoveryNodeRoles.contains(DiscoveryNodeRole.INDEX_ROLE);
        })).filter(n -> masterName.equals(n) == false).findFirst().get();
    }

    private void startIndexingAndMasterNode(Settings additionalSettings) {
        startMasterAndIndexNode(
            Settings.builder().put(disableIndexingDiskAndMemoryControllersNodeSettings()).put(additionalSettings).build()
        );
    }

    private static void assertDirectoryConsistency(List<BlobMetadata> blobs, BlobContainer translogBlobContainer, ShardId shardId)
        throws IOException {
        long totalOps = 0;
        HashSet<Long> referencedFiles = new HashSet<>();
        for (BlobMetadata blob : blobs) {
            long generation = Long.parseLong(blob.name());
            try (StreamInput streamInput = new InputStreamStreamInput(translogBlobContainer.readBlob(operationPurpose, blob.name()))) {
                CompoundTranslogHeader header = CompoundTranslogHeader.readFromStore(blob.name(), streamInput);
                TranslogMetadata metadata = header.metadata().get(shardId);
                totalOps += metadata.operations().totalOps();
                assertThat(metadata.directory().estimatedOperationsToRecover(), equalTo(totalOps));
                Set<Long> actualReferenced = Arrays.stream(metadata.directory().referencedTranslogFileOffsets())
                    .mapToLong(r -> generation - r)
                    .boxed()
                    .collect(Collectors.toSet());

                assertThat(actualReferenced, equalTo(referencedFiles));
                if (metadata.operations().totalOps() > 0) {
                    referencedFiles.add(generation);
                }
            }
        }
    }

    private static void assertTranslogBlobsExist(Set<TranslogReplicator.BlobTranslogFile> shouldExist, BlobContainer container)
        throws IOException {
        for (TranslogReplicator.BlobTranslogFile translogFile : shouldExist) {
            assertTrue(container.blobExists(operationPurpose, translogFile.blobName()));
        }
    }

}
