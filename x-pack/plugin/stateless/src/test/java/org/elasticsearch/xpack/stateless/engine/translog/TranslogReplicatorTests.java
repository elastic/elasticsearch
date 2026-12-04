/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine.translog;

import org.apache.logging.log4j.Level;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.ProjectStateRegistry;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.support.BlobMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.engine.IndexOperationBatch;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.threadpool.DefaultBuiltInExecutorBuilders;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.zip.CRC32;

import static org.elasticsearch.indices.recovery.RecoverySourceHandlerTests.generateOperation;
import static org.elasticsearch.xpack.stateless.engine.translog.TranslogRecoveryMetrics.TRANSLOG_FILES_NETWORK_TIME_METRIC;
import static org.elasticsearch.xpack.stateless.engine.translog.TranslogRecoveryMetrics.TRANSLOG_FILES_SIZE_METRIC;
import static org.elasticsearch.xpack.stateless.engine.translog.TranslogRecoveryMetrics.TRANSLOG_FILES_TOTAL_METRIC;
import static org.elasticsearch.xpack.stateless.engine.translog.TranslogRecoveryMetrics.TRANSLOG_OPERATIONS_SIZE_METRIC;
import static org.elasticsearch.xpack.stateless.engine.translog.TranslogRecoveryMetrics.TRANSLOG_OPERATIONS_TOTAL_METRIC;
import static org.elasticsearch.xpack.stateless.engine.translog.TranslogRecoveryMetrics.TRANSLOG_REPLAY_TIME_METRIC;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TranslogReplicatorTests extends ESTestCase {

    private ThreadPool threadPool;

    @Before
    public void createThreadPool() {
        // TODO: Eventually we will move to more complicated scheduling logic than scheduleAtFixedRate. At that time switch to
        // DeterministicTaskQueue (which does not support scheduleAtFixedRate)
        threadPool = new TestThreadPool(TranslogReplicatorTests.class.getSimpleName());
    }

    @After
    public void stopThreadPool() {
        ThreadPool.terminate(threadPool, 10L, TimeUnit.SECONDS);
    }

    private static Settings getSettings() {
        // Lower the flush intervals to reduce test runtime
        return Settings.builder()
            .put(TranslogReplicator.FLUSH_RETRY_INITIAL_DELAY_SETTING.getKey(), TimeValue.timeValueMillis(randomLongBetween(10, 20)))
            .put(TranslogReplicator.FLUSH_INTERVAL_SETTING.getKey(), TimeValue.timeValueMillis(randomLongBetween(50, 75)))
            .build();
    }

    public void testSlowRecoveryWarningWithNoBlobs() throws Exception {
        BlobContainer blobContainer = mock(BlobContainer.class);
        when(blobContainer.listBlobs(OperationPurpose.TRANSLOG)).thenReturn(Map.of());
        var reader = new TranslogReplicatorReader(blobContainer, new ShardId(new Index("name", "uuid"), 0));

        try (var mockLog = MockLog.capture(TranslogReplicatorReader.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "slow recovery warning with no blobs",
                    TranslogReplicatorReader.class.getCanonicalName(),
                    Level.WARN,
                    "*slow stateless translog recovery*blobsToRead_count=0, blobsToRead_first=N/A, blobsToRead_last=N/A*"
                )
            );
            reader.close(TimeValue.timeValueSeconds(60));
            mockLog.awaitAllExpectationsMatched();
        }
    }

    public void testTranslogBytesAreSyncedPeriodically() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(4);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();
        translogReplicator.add(shardId, serialized[1], 1, new Translog.Location(0, currentLocation, serialized[1].length()));
        currentLocation += serialized[1].length();
        translogReplicator.add(shardId, serialized[3], 3, new Translog.Location(0, currentLocation, serialized[3].length()));
        currentLocation += serialized[3].length();
        Translog.Location finalLocation = new Translog.Location(0, currentLocation, serialized[2].length());
        translogReplicator.add(shardId, serialized[2], 2, finalLocation);

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, finalLocation, future);
        future.actionGet();

        assertThat(compoundFiles.size(), equalTo(Math.toIntExact(translogReplicator.getMaxUploadedFile() + 1)));

        assertTranslogContains(
            objectStoreService.getTranslogBlobContainer(),
            shardId,
            operations[0],
            operations[1],
            operations[3],
            operations[2]
        );
    }

    /// A shard registers with the translog replicator when its recovery starts, so a shard closed before that (e.g.
    /// while its recovery is queued) unregisters without ever having registered.
    public void testUnregisterShardThatNeverRegistered() throws IOException {
        final var shardId = new ShardId(new Index("name", "uuid"), 0);
        final long primaryTerm = randomLongBetween(0, 10);

        final var translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            mockObjectStoreService(new ArrayList<>()),
            mockConsistencyService(),
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();

        assertFalse(translogReplicator.isRegistered(shardId));
        translogReplicator.unregister(shardId);
        assertFalse(translogReplicator.isRegistered(shardId));

        // The shard can still register and unregister afterwards
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});
        assertTrue(translogReplicator.isRegistered(shardId));
        translogReplicator.unregister(shardId);
        assertFalse(translogReplicator.isRegistered(shardId));
        expectThrows(AlreadyClosedException.class, () -> translogReplicator.isSyncNeeded(shardId));
    }

    public void testTranslogReplicatorReaderMinMaxSeqNo() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(6);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();
        translogReplicator.add(shardId, serialized[1], 1, new Translog.Location(0, currentLocation, serialized[1].length()));
        currentLocation += serialized[1].length();
        Translog.Location intermediateLocation = new Translog.Location(0, currentLocation, serialized[3].length());
        translogReplicator.add(shardId, serialized[3], 3, intermediateLocation);
        currentLocation += serialized[3].length();

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, intermediateLocation, future);
        future.actionGet();

        translogReplicator.add(shardId, serialized[5], 5, new Translog.Location(0, currentLocation, serialized[5].length()));
        currentLocation += serialized[5].length();
        translogReplicator.add(shardId, serialized[2], 2, new Translog.Location(0, currentLocation, serialized[2].length()));
        currentLocation += serialized[2].length();
        Translog.Location finalLocation = new Translog.Location(0, currentLocation, serialized[4].length());
        translogReplicator.add(shardId, serialized[4], 4, finalLocation);

        future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, finalLocation, future);
        future.actionGet();

        assertThat(compoundFiles.size(), equalTo(Math.toIntExact(translogReplicator.getMaxUploadedFile() + 1)));

        assertTranslogContains(
            objectStoreService.getTranslogBlobContainer(),
            shardId,
            0,
            5,
            0,
            () -> false,
            operations[0],
            operations[1],
            operations[3],
            operations[5],
            operations[2],
            operations[4]
        );

        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, 1, 1, 0, () -> false, operations[1]);
        assertTranslogContains(
            objectStoreService.getTranslogBlobContainer(),
            shardId,
            1,
            3,
            0,
            () -> false,
            operations[1],
            operations[3],
            operations[2]
        );
        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, 4, 5, 0, () -> false, operations[5], operations[4]);
        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, 8, 10, 0, () -> false);
    }

    public void testBatchOperationsAreSyncedAndReadBack() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        List<Long> persistedSeqNos = Collections.synchronizedList(new ArrayList<>());
        translogReplicator.register(shardId, primaryTerm, seqNos -> {
            for (int i = seqNos.offset; i < seqNos.offset + seqNos.length; i++) {
                persistedSeqNos.add(seqNos.longs[i]);
            }
        });

        Translog.Operation[] singles = generateRandomOperations(2);
        Translog.Serialized[] serializedSingles = serializeOperations(singles);
        IndexOperationBatch.TranslogRecord batch = buildBatch(
            List.of(Map.of("k", "v0"), Map.of("k", "v1"), Map.of("k", "v2")),
            2L,
            primaryTerm
        );
        Translog.Serialized serializedBatch = serializeBatch(batch);

        long currentLocation = 0;
        translogReplicator.add(shardId, serializedSingles[0], 0, new Translog.Location(0, currentLocation, serializedSingles[0].length()));
        currentLocation += serializedSingles[0].length();
        translogReplicator.add(shardId, serializedSingles[1], 1, new Translog.Location(0, currentLocation, serializedSingles[1].length()));
        currentLocation += serializedSingles[1].length();
        Translog.Location finalLocation = new Translog.Location(0, currentLocation, serializedBatch.length());
        translogReplicator.addRecord(shardId, serializedBatch, new long[] { 2, 3, 4 }, finalLocation);

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, finalLocation, future);
        future.actionGet();

        // The reader explodes the batch record into its individual operations, in order.
        List<Translog.Operation> exploded = batch.explode();
        assertTranslogContains(
            objectStoreService.getTranslogBlobContainer(),
            shardId,
            singles[0],
            singles[1],
            exploded.get(0),
            exploded.get(1),
            exploded.get(2)
        );

        // Sequence-number range filtering applies to the operations inside a batch record.
        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, 3, 3, 0, () -> false, exploded.get(1));

        // Every operation in the batch was reported persisted after upload.
        assertThat(persistedSeqNos, hasItems(0L, 1L, 2L, 3L, 4L));
    }

    public void testBatchOnlyBlobCountsLogicalOperations() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        int docCount = randomIntBetween(2, 5);
        List<Map<String, Object>> docs = new ArrayList<>(docCount);
        long[] seqNos = new long[docCount];
        for (int i = 0; i < docCount; i++) {
            docs.add(Map.of("k", "v" + i));
            seqNos[i] = i;
        }
        IndexOperationBatch.TranslogRecord batch = buildBatch(docs, 0L, primaryTerm);
        Translog.Serialized serializedBatch = serializeBatch(batch);
        Translog.Location location = new Translog.Location(0, 0, serializedBatch.length());
        translogReplicator.addRecord(shardId, serializedBatch, seqNos, location);

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, location, future);
        future.actionGet();

        // One record, docCount logical operations: the reader must return every exploded op and terminate cleanly.
        List<Translog.Operation> exploded = batch.explode();
        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, exploded.toArray(new Translog.Operation[0]));
    }

    private static IndexOperationBatch.TranslogRecord buildBatch(List<Map<String, Object>> docs, long firstSeqNo, long primaryTerm)
        throws IOException {
        List<BytesReference> sources = new ArrayList<>(docs.size());
        for (Map<String, Object> doc : docs) {
            try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON.xContent())) {
                builder.map(doc);
                sources.add(BytesReference.bytes(builder));
            }
        }
        final BytesReference batchData;
        try (EscfBatch escf = EscfEncoder.encode(sources, XContentType.JSON)) {
            batchData = new BytesArray(escf.data().toBytesRef(), true);
        }
        final int docCount = docs.size();
        final byte[] statuses = new byte[docCount]; // all ROW_INDEXED
        final long[] seqNos = new long[docCount];
        final long[] versions = new long[docCount];
        final long[] timestamps = new long[docCount];
        final XContentType[] types = new XContentType[docCount];
        final BytesRef[] uids = new BytesRef[docCount];
        for (int i = 0; i < docCount; i++) {
            seqNos[i] = firstSeqNo + i;
            versions[i] = 1L;
            timestamps[i] = -1L;
            types[i] = XContentType.JSON;
            uids[i] = Uid.encodeId("doc-" + i);
        }
        return new IndexOperationBatch.TranslogRecord(
            primaryTerm,
            statuses,
            seqNos,
            versions,
            timestamps,
            types,
            uids,
            null,
            null,
            batchData
        );
    }

    private static Translog.Serialized serializeBatch(IndexOperationBatch.TranslogRecord batch) throws IOException {
        try (RecyclerBytesStreamOutput out = new RecyclerBytesStreamOutput(BytesRefRecycler.NON_RECYCLING_INSTANCE)) {
            Translog.writeBatchHeaderWithSize(out, batch);
            return Translog.Serialized.create(out.bytes(), batch.batchData(), new CRC32());
        }
    }

    public void testTranslogReplicatorReaderStartingTranslogFile() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(6);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();
        translogReplicator.add(shardId, serialized[1], 1, new Translog.Location(0, currentLocation, serialized[1].length()));
        currentLocation += serialized[1].length();
        Translog.Location intermediateLocation = new Translog.Location(0, currentLocation, serialized[2].length());
        translogReplicator.add(shardId, serialized[2], 2, intermediateLocation);
        currentLocation += serialized[2].length();

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, intermediateLocation, future);
        future.actionGet();

        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, operations[0], operations[1], operations[2]);

        assertThat(
            translogReplicator.getMaxUploadedFile(),
            equalTo((long) objectStoreService.getTranslogBlobContainer().listBlobs(OperationPurpose.TRANSLOG).size() - 1)
        );
        long startRecoveryFile = translogReplicator.getMaxUploadedFile() + 1;

        translogReplicator.add(shardId, serialized[3], 3, new Translog.Location(0, currentLocation, serialized[3].length()));
        currentLocation += serialized[5].length();
        translogReplicator.add(shardId, serialized[4], 4, new Translog.Location(0, currentLocation, serialized[4].length()));
        currentLocation += serialized[2].length();
        Translog.Location finalLocation = new Translog.Location(0, currentLocation, serialized[5].length());
        translogReplicator.add(shardId, serialized[5], 5, finalLocation);

        future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, finalLocation, future);
        future.actionGet();

        assertThat(
            translogReplicator.getMaxUploadedFile(),
            equalTo((long) objectStoreService.getTranslogBlobContainer().listBlobs(OperationPurpose.TRANSLOG).size() - 1)
        );

        assertTranslogContains(
            objectStoreService.getTranslogBlobContainer(),
            shardId,
            operations[0],
            operations[1],
            operations[2],
            operations[3],
            operations[4],
            operations[5]
        );

        assertTranslogContains(
            objectStoreService.getTranslogBlobContainer(),
            shardId,
            0,
            Long.MAX_VALUE,
            startRecoveryFile,
            () -> false,
            operations[3],
            operations[4],
            operations[5]
        );
    }

    public void testTranslogReplicatorReaderUsesDirectoryToSkipFiles() throws Exception {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(6);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();
        translogReplicator.add(shardId, serialized[1], 1, new Translog.Location(0, currentLocation, serialized[1].length()));
        currentLocation += serialized[1].length();
        translogReplicator.add(shardId, serialized[2], 2, new Translog.Location(0, currentLocation, serialized[2].length()));
        currentLocation += serialized[2].length();

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future);
        future.actionGet();

        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, operations[0], operations[1], operations[2]);

        assertThat(
            translogReplicator.getMaxUploadedFile(),
            equalTo((long) objectStoreService.getTranslogBlobContainer().listBlobs(OperationPurpose.TRANSLOG).size() - 1)
        );
        long commitFileNewStartingPoint = translogReplicator.getMaxUploadedFile() + 1;

        translogReplicator.add(shardId, serialized[3], 3, new Translog.Location(0, currentLocation, serialized[3].length()));
        currentLocation += serialized[3].length();
        translogReplicator.add(shardId, serialized[4], 4, new Translog.Location(0, currentLocation, serialized[4].length()));
        currentLocation += serialized[4].length();

        future = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future);
        future.actionGet();

        assertThat(
            translogReplicator.getMaxUploadedFile(),
            equalTo((long) objectStoreService.getTranslogBlobContainer().listBlobs(OperationPurpose.TRANSLOG).size() - 1)
        );

        assertTranslogContains(
            objectStoreService.getTranslogBlobContainer(),
            shardId,
            operations[0],
            operations[1],
            operations[2],
            operations[3],
            operations[4]
        );

        translogReplicator.markShardCommitUploaded(shardId, commitFileNewStartingPoint);

        assertThat(
            translogReplicator.getActiveTranslogFiles().stream().filter(f -> f.generation() < commitFileNewStartingPoint).count(),
            equalTo(0L)
        );

        translogReplicator.add(shardId, serialized[5], 5, new Translog.Location(0, currentLocation, serialized[5].length()));

        future = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future);
        future.actionGet();

        assertThat(
            translogReplicator.getMaxUploadedFile(),
            equalTo((long) objectStoreService.getTranslogBlobContainer().listBlobs(OperationPurpose.TRANSLOG).size() - 1)
        );

        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, operations[3], operations[4], operations[5]);
    }

    public void testListenerThreadContextPreserved() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);
        String header = "header";
        String preserved = "preserved";

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Serialized serialized = new Translog.Serialized(new BytesArray(new byte[4]), new BytesArray(new byte[16]), 0);
        Translog.Location location = new Translog.Location(0, 0, serialized.length());
        translogReplicator.add(shardId, serialized, 0, location);

        AtomicReference<String> value = new AtomicReference<>();
        PlainActionFuture<Void> future = new PlainActionFuture<>();

        threadPool.getThreadContext().putHeader(header, preserved);

        ActionListener<Void> listener = new ActionListener<>() {
            @Override
            public void onResponse(Void unused) {
                value.set(threadPool.getThreadContext().getHeader(header));
                future.onResponse(unused);
            }

            @Override
            public void onFailure(Exception e) {
                future.onFailure(e);
            }
        };
        if (randomBoolean()) {
            translogReplicator.sync(shardId, location, listener);
        } else {
            translogReplicator.syncAll(shardId, listener);
        }
        threadPool.getThreadContext().stashContext();
        assertNull(threadPool.getThreadContext().getHeader(header));

        future.actionGet();
        assertThat(value.get(), equalTo(preserved));
    }

    public void testTranslogBytesAreSyncedWhenReachingSizeThreshold() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        int threshold = randomIntBetween(128, 512);
        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            Settings.builder()
                .put(TranslogReplicator.FLUSH_INTERVAL_SETTING.getKey(), TimeValue.timeValueDays(1))
                .put(TranslogReplicator.FLUSH_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(threshold))
                .build(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        ArrayList<Translog.Operation> operations = new ArrayList<>();
        ArrayList<Translog.Serialized> serialized = new ArrayList<>();
        int bytes = 0;
        int seqNo = 0;
        // Stop as soon as we're at, or have exceeded the threshold. We don't want to reintroduce
        // the race from https://github.com/elastic/elasticsearch/issues/148545
        while (bytes < threshold) {
            Translog.Operation operation = generateOperation(seqNo++);
            operations.add(operation);
            Translog.Serialized s = serializeOperations(new Translog.Operation[] { operation })[0];
            serialized.add(s);
            bytes += s.length();
        }

        Translog.Location location = new Translog.Location(0, 0, 0);
        long currentLocation = 0;
        seqNo = 0;
        for (Translog.Serialized s : serialized) {
            location = new Translog.Location(0, currentLocation, s.length());
            translogReplicator.add(shardId, s, seqNo++, location);
            currentLocation += s.length();
        }

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, location, future);
        safeGet(future);

        assertThat(compoundFiles.size(), equalTo(Math.toIntExact(translogReplicator.getMaxUploadedFile() + 1)));
        Translog.Operation[] expectedOperations = operations.toArray(new Translog.Operation[0]);
        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, expectedOperations);

    }

    public void testTranslogBytesAreSyncedAfterRetry() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        AtomicInteger attempt = new AtomicInteger(0);
        ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
        when(objectStoreService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        doAnswer(invocation -> {
            if (attempt.incrementAndGet() < 3) {
                invocation.<ActionListener<Void>>getArgument(4).onFailure(new IOException("test"));
            } else {
                compoundFiles.add(getBytes(invocation.getArgument(1)));
                invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            }
            return null;
        }).when(objectStoreService).uploadTranslogFile(any(), any(), any(), any(), any());

        BlobContainer blobContainer = mock(BlobContainer.class);
        doAnswer(invocation -> {
            var map = new LinkedHashMap<String, BlobMetadata>();
            for (int i = 0; i < compoundFiles.size(); i++) {
                String filename = Strings.format("%019d", i);
                map.put(filename, new BlobMetadata(filename, compoundFiles.get(i).length()));
            }
            return map;
        }).when(blobContainer).listBlobs(OperationPurpose.TRANSLOG);
        doAnswer(invocation -> {
            String filename = invocation.getArgument(1);
            int index = Integer.parseInt(filename);
            return compoundFiles.get(index).streamInput();
        }).when(blobContainer).readBlob(eq(OperationPurpose.TRANSLOG), any());
        doReturn(blobContainer).when(objectStoreService).getTranslogBlobContainer();
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(4);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();
        translogReplicator.add(shardId, serialized[1], 1, new Translog.Location(0, currentLocation, serialized[1].length()));
        currentLocation += serialized[1].length();
        translogReplicator.add(shardId, serialized[3], 3, new Translog.Location(0, currentLocation, serialized[3].length()));
        currentLocation += serialized[3].length();
        Translog.Location finalLocation = new Translog.Location(0, currentLocation, serialized[2].length());
        translogReplicator.add(shardId, serialized[2], 2, finalLocation);

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, finalLocation, future);
        future.actionGet();

        assertThat(compoundFiles.size(), equalTo(Math.toIntExact(translogReplicator.getMaxUploadedFile() + 1)));
        assertTranslogContains(
            objectStoreService.getTranslogBlobContainer(),
            shardId,
            operations[0],
            operations[1],
            operations[3],
            operations[2]
        );
    }

    public void testTranslogUploadRecordsAttemptsAndTotalDuration() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);
        int failedAttempts = between(0, 3);
        long attemptMillis = randomLongBetween(1, 1_000);

        // create a new thread pool to that has specific time so we can check the total duration histogram
        AtomicLong time = new AtomicLong(0);
        ThreadPool newThreadPool = new TestThreadPool(TranslogReplicatorTests.class.getSimpleName()) {
            @Override
            public long relativeTimeInMillis() {
                return time.get();
            }
        };
        ThreadPool.terminate(threadPool, 10L, TimeUnit.SECONDS);
        threadPool = newThreadPool;

        AtomicInteger attempt = new AtomicInteger(0);
        ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
        when(objectStoreService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        doAnswer(invocation -> {
            time.addAndGet(attemptMillis);
            if (attempt.incrementAndGet() <= failedAttempts) {
                invocation.<ActionListener<Void>>getArgument(4).onFailure(new IOException("test"));
            } else {
                invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            }
            return null;
        }).when(objectStoreService).uploadTranslogFile(any(), any(), any(), any(), any());

        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            mockConsistencyService(),
            false,
            (sId) -> primaryTerm,
            meterRegistry
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Serialized[] serialized = serializeOperations(generateRandomOperations(1));
        Translog.Location location = new Translog.Location(0, 0, serialized[0].length());
        translogReplicator.add(shardId, serialized[0], 0, location);

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, location, future);
        safeGet(future);

        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_HISTOGRAM, TranslogReplicator.TRANSLOG_UPLOAD_ATTEMPTS_HISTOGRAM)
                .stream()
                .map(Measurement::getLong)
                .toList(),
            equalTo(List.of(failedAttempts + 1L))
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_HISTOGRAM, TranslogReplicator.TRANSLOG_UPLOAD_TOTAL_DURATION_HISTOGRAM)
                .stream()
                .map(Measurement::getLong)
                .toList(),
            equalTo(List.of((failedAttempts + 1) * attemptMillis))
        );
    }

    // Test a sync that hits the exact number of bytes is completed and a location 1 byte past the amount flushed will wait on the next
    // flush
    public void testTranslogBytesAreSyncedEdgeCondition() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);
        AtomicReference<CountDownLatch> blockerRef = new AtomicReference<>(new CountDownLatch(0));

        ObjectStoreService objectStoreService = mockObjectStoreService(new ArrayList<>(), blockerRef);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Serialized serialized = new Translog.Serialized(new BytesArray(new byte[4]), new BytesArray(new byte[16]), 0);
        Translog.Location location = new Translog.Location(0, 0, serialized.length());
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.add(shardId, serialized, 0, location);
        translogReplicator.sync(shardId, location, future);
        future.actionGet();

        PlainActionFuture<Void> synchronouslyCompleteFuture = new PlainActionFuture<>();
        translogReplicator.sync(shardId, location, synchronouslyCompleteFuture);
        assertTrue(synchronouslyCompleteFuture.isDone());

        PlainActionFuture<Void> synchronouslyIncompleteFuture = new PlainActionFuture<>();
        Translog.Location incompleteLocation = new Translog.Location(
            location.generation(),
            location.translogLocation() + location.size(),
            5
        );
        CountDownLatch blocker = new CountDownLatch(1);
        blockerRef.set(blocker);
        translogReplicator.add(shardId, new Translog.Serialized(new BytesArray(new byte[1]), null, 0), 1, incompleteLocation);
        translogReplicator.sync(shardId, incompleteLocation, synchronouslyIncompleteFuture);
        assertFalse(synchronouslyIncompleteFuture.isDone());
        blocker.countDown();
        synchronouslyIncompleteFuture.actionGet();
    }

    public void testTranslogNotFlushedUntilSyncRequested() throws Exception {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        PlainActionFuture<Void> syncStartedFuture = new PlainActionFuture<>();

        ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
        when(objectStoreService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        doAnswer(invocation -> {
            syncStartedFuture.onResponse(null);
            invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            return null;
        }).when(objectStoreService).uploadTranslogFile(any(), any(), any(), any(), any());
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, (seqNo) -> {});

        Translog.Operation[] operations = generateRandomOperations(4);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();
        Translog.Location intermediateLocation = new Translog.Location(0, currentLocation, serialized[1].length());
        translogReplicator.add(shardId, serialized[1], 1, intermediateLocation);

        expectThrows(ElasticsearchTimeoutException.class, () -> syncStartedFuture.actionGet(300, TimeUnit.MILLISECONDS));

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        if (randomBoolean()) {
            translogReplicator.sync(shardId, intermediateLocation, future);
        } else {
            translogReplicator.syncAll(shardId, future);
        }

        syncStartedFuture.actionGet();
        future.actionGet();
    }

    public void testTranslogSyncOnlyCompletedOnceAllPriorFilesSynced() throws Exception {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        CountDownLatch intermediateStartedLatch = new CountDownLatch(1);
        CountDownLatch finalSyncStartedLatch = new CountDownLatch(1);
        AtomicReference<ActionListener<Void>> firstSyncCompleter = new AtomicReference<>();

        ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
        when(objectStoreService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        doAnswer(invocation -> {
            var metadata = CompoundTranslogHeader.readFromStore("test", invocation.<BytesReference>getArgument(1).streamInput()).metadata();
            if (metadata.get(shardId).operations().maxSeqNo() == 1L) {
                firstSyncCompleter.set(invocation.getArgument(4));
                intermediateStartedLatch.countDown();
                return null;
            }
            if (metadata.get(shardId).operations().maxSeqNo() == 3L) {
                finalSyncStartedLatch.countDown();
            }
            invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            return null;
        }).when(objectStoreService).uploadTranslogFile(any(), any(), any(), any(), any());
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(4);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();
        Translog.Location intermediateLocation = new Translog.Location(0, currentLocation, serialized[1].length());
        translogReplicator.add(shardId, serialized[1], 1, intermediateLocation);
        currentLocation += serialized[1].length();

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, intermediateLocation, future);
        safeAwait(intermediateStartedLatch);
        expectThrows(ElasticsearchTimeoutException.class, () -> future.actionGet(300, TimeUnit.MILLISECONDS));

        translogReplicator.add(shardId, serialized[2], 2, new Translog.Location(0, currentLocation, serialized[2].length()));
        currentLocation += serialized[2].length();
        Translog.Location finalLocation = new Translog.Location(0, currentLocation, serialized[3].length());
        translogReplicator.add(shardId, serialized[3], 3, finalLocation);

        PlainActionFuture<Void> future2 = new PlainActionFuture<>();
        translogReplicator.sync(shardId, finalLocation, future2);
        safeAwait(finalSyncStartedLatch);
        expectThrows(ElasticsearchTimeoutException.class, () -> future2.actionGet(300, TimeUnit.MILLISECONDS));

        firstSyncCompleter.get().onResponse(null);

        future.actionGet();
        future2.actionGet();
    }

    public void testCompoundTranslogFile() throws Exception {
        ShardId shardId1 = new ShardId(new Index("name1", "uuid"), 0);
        ShardId shardId2 = new ShardId(new Index("name2", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId1, primaryTerm, seqNo -> {});
        translogReplicator.register(shardId2, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(4);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId2, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        translogReplicator.add(shardId1, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();
        Translog.Location finalLocationShard1 = new Translog.Location(0, currentLocation, serialized[1].length());
        translogReplicator.add(shardId1, serialized[1], 1, finalLocationShard1);
        translogReplicator.add(shardId2, serialized[1], 1, finalLocationShard1);
        currentLocation += serialized[1].length();
        Translog.Location intermediateLocationShard2 = new Translog.Location(0, currentLocation, serialized[3].length());
        translogReplicator.add(shardId2, serialized[3], 3, intermediateLocationShard2);
        currentLocation += serialized[3].length();

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId1, future);
        future.actionGet();
        PlainActionFuture<Void> future2 = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId2, future2);
        future2.actionGet();

        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId1, operations[0], operations[1]);

        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId2, operations[0], operations[1], operations[3]);

        Translog.Location finalLocationShard2 = new Translog.Location(0, currentLocation, serialized[2].length());

        PlainActionFuture<Void> future3 = new PlainActionFuture<>();
        translogReplicator.add(shardId2, serialized[2], 2, finalLocationShard2);
        translogReplicator.sync(shardId2, finalLocationShard2, future3);
        future3.actionGet();

        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId1, operations[0], operations[1]);

        assertTranslogContains(
            objectStoreService.getTranslogBlobContainer(),
            shardId2,
            operations[0],
            operations[1],
            operations[3],
            operations[2]
        );
    }

    public void testSyncAll() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(4);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();
        translogReplicator.add(shardId, serialized[1], 1, new Translog.Location(0, currentLocation, serialized[1].length()));
        currentLocation += serialized[1].length();
        translogReplicator.add(shardId, serialized[3], 3, new Translog.Location(0, currentLocation, serialized[3].length()));
        currentLocation += serialized[3].length();
        Translog.Location finalLocation = new Translog.Location(0, currentLocation, serialized[2].length());
        translogReplicator.add(shardId, serialized[2], 2, finalLocation);

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future);
        future.actionGet();

        assertThat(compoundFiles.size(), equalTo(Math.toIntExact(translogReplicator.getMaxUploadedFile() + 1)));

        Translog.Operation[] expectedOperations = { operations[0], operations[1], operations[3], operations[2] };
        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, expectedOperations);
    }

    public void testListenerCompletionWithStalePrimaryTerm() throws Exception {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm + 1
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(1);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future);

        assertBusy(() -> {
            assertThat(compoundFiles.size(), equalTo(1));
            assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, operations[0]);
        });

        assertThat(expectThrows(AlreadyClosedException.class, future::actionGet).getMessage(), containsString("primary term is stale"));
        translogReplicator.unregister(shardId);
    }

    /**
     * The primary term is looked up in the live cluster state, so the index may be deleted while an upload is being validated. Here the
     * deletion lands just after the sync has been accepted, at which point the lookup starts returning {@link Long#MIN_VALUE}. The sync
     * must still complete rather than tripping an assertion on the changed term.
     */
    public void testIndexDeletedAfterSyncAccepted() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);
        AtomicLong currentPrimaryTerm = new AtomicLong(primaryTerm);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> currentPrimaryTerm.get()
        );
        translogReplicator.doStart();
        // The persisted seqNos consumer runs after the sync has been accepted, so use it to simulate the index deletion at that point
        translogReplicator.register(shardId, primaryTerm, seqNos -> currentPrimaryTerm.set(Long.MIN_VALUE));

        Translog.Operation[] operations = generateRandomOperations(1);
        Translog.Serialized[] serialized = serializeOperations(operations);
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, 0, serialized[0].length()));

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future);
        safeGet(future);

        assertThat(currentPrimaryTerm.get(), equalTo(Long.MIN_VALUE));
        translogReplicator.unregister(shardId);
    }

    /**
     * If the index is deleted before an upload is validated, the primary term lookup returns {@link Long#MIN_VALUE}. The shard's pending
     * sync listeners must then be failed rather than left waiting for the shard to close.
     */
    public void testListenerCompletionWithDeletedIndex() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> Long.MIN_VALUE
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(1);
        Translog.Serialized[] serialized = serializeOperations(operations);
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, 0, serialized[0].length()));

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future);

        assertThat(
            expectThrows(AlreadyClosedException.class, () -> future.actionGet(SAFE_AWAIT_TIMEOUT)).getMessage(),
            containsString("primary term is stale")
        );
        translogReplicator.unregister(shardId);
    }

    public void testTranslogReplicatorReaderCanCancel() throws Exception {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(4);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();
        translogReplicator.add(shardId, serialized[1], 1, new Translog.Location(0, currentLocation, serialized[1].length()));
        currentLocation += serialized[1].length();
        Translog.Location intermediateLocation = new Translog.Location(0, currentLocation, serialized[2].length());
        translogReplicator.add(shardId, serialized[2], 2, intermediateLocation);
        currentLocation += serialized[2].length();

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, intermediateLocation, future);
        future.actionGet();

        currentLocation += serialized[3].length();
        Translog.Location finalLocation = new Translog.Location(0, currentLocation, serialized[3].length());
        translogReplicator.add(shardId, serialized[3], 3, finalLocation);

        future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, finalLocation, future);
        future.actionGet();

        assertThat(compoundFiles.size(), greaterThan(1));
        assertThat(compoundFiles.size(), equalTo(Math.toIntExact(translogReplicator.getMaxUploadedFile() + 1)));

        assertTranslogContains(
            objectStoreService.getTranslogBlobContainer(),
            shardId,
            0,
            3,
            0,
            () -> false,
            operations[0],
            operations[1],
            operations[2],
            operations[3]
        );

        List<Boolean> isClosing = Arrays.asList(randomBoolean(), true);
        AtomicInteger n = new AtomicInteger();

        expectThrows(
            AlreadyClosedException.class,
            () -> assertTranslogContains(
                objectStoreService.getTranslogBlobContainer(),
                shardId,
                0,
                3,
                0,
                () -> isClosing.get(n.getAndIncrement()),
                operations[0],
                operations[1],
                operations[2],
                operations[3]
            )
        );
    }

    public void testCompleteListenerWithExceptionWhenShardIsUnregistered() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        CountDownLatch latch = new CountDownLatch(1);
        ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
        when(objectStoreService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        doAnswer(invocation -> {
            safeAwait(latch);
            invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            return null;
        }).when(objectStoreService).uploadTranslogFile(any(), any(), any(), any(), any());
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(1);
        Translog.Serialized[] serialized = serializeOperations(operations);
        Translog.Location location = new Translog.Location(0, 0, serialized[0].length());
        translogReplicator.add(shardId, serialized[0], 0, location);

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        if (randomBoolean()) {
            translogReplicator.syncAll(shardId, future);
        } else {
            translogReplicator.sync(shardId, location, future);
        }
        translogReplicator.unregister(shardId);
        latch.countDown();

        expectThrows(AlreadyClosedException.class, future::actionGet);
    }

    public void testAddThrowsWhenShardUnregistered() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);
        ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
        when(objectStoreService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(1);
        Translog.Serialized[] serialized = serializeOperations(operations);
        Translog.Location location = new Translog.Location(0, 0, serialized[0].length());

        translogReplicator.unregister(shardId);
        expectThrows(AlreadyClosedException.class, () -> translogReplicator.add(shardId, serialized[0], 0, location));
    }

    public void testReplicatorReaderHandlesConcurrentDeleteIfNotInDirectory() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        ShardId shardId2 = new ShardId(new Index("name", "uuid2"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});
        translogReplicator.register(shardId2, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(3);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future);
        future.actionGet();

        assertThat(compoundFiles.size(), equalTo(1));

        translogReplicator.add(shardId, serialized[1], 1, new Translog.Location(0, currentLocation, serialized[1].length()));

        PlainActionFuture<Void> future2 = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future2);
        future2.actionGet();

        assertThat(compoundFiles.size(), equalTo(2));

        // Unregister so that the last translog file will not contain a directory
        translogReplicator.unregister(shardId);

        translogReplicator.add(shardId2, serialized[2], 2, new Translog.Location(0, 0, serialized[2].length()));

        PlainActionFuture<Void> future3 = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId2, future3);
        future3.actionGet();

        assertThat(compoundFiles.size(), equalTo(3));

        // List call happens in ctor
        TranslogReplicatorReader reader = new TranslogReplicatorReader(objectStoreService.getTranslogBlobContainer(), shardId);

        // Delete file with shard 2 operations
        compoundFiles.set(2, null);

        // If the translog recovery start file has advanced past the missing hole, then we get all the operations
        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, operations[0], operations[1]);
    }

    public void testReplicatorReaderStopsRecoveringWhenMissingExpectedDirectoryFilesWhenAtTheBeginning() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(4);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future);
        future.actionGet();

        assertThat(compoundFiles.size(), equalTo(1));

        translogReplicator.add(shardId, serialized[1], 1, new Translog.Location(0, currentLocation, serialized[1].length()));
        currentLocation += serialized[1].length();

        PlainActionFuture<Void> future2 = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future2);
        future2.actionGet();

        assertThat(compoundFiles.size(), equalTo(2));

        translogReplicator.add(shardId, serialized[3], 3, new Translog.Location(0, currentLocation, serialized[3].length()));
        currentLocation += serialized[3].length();
        Translog.Location finalLocation = new Translog.Location(0, currentLocation, serialized[2].length());
        translogReplicator.add(shardId, serialized[2], 2, finalLocation);

        PlainActionFuture<Void> future3 = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future3);
        future3.actionGet();

        assertThat(compoundFiles.size(), equalTo(Math.toIntExact(translogReplicator.getMaxUploadedFile() + 1)));

        compoundFiles.set(0, null);

        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId);

        // If the translog recovery start file has advanced past the missing hole, then we get all the operations
        assertTranslogContains(
            objectStoreService.getTranslogBlobContainer(),
            shardId,
            0,
            Long.MAX_VALUE,
            1,
            () -> false,
            operations[1],
            operations[3],
            operations[2]
        );
    }

    public void testReplicatorReaderStopsRecoveringAfterHoleInExpectedDirectoryFiles() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(4);
        Translog.Serialized[] serialized = serializeOperations(operations);
        long currentLocation = 0;
        translogReplicator.add(shardId, serialized[0], 0, new Translog.Location(0, currentLocation, serialized[0].length()));
        currentLocation += serialized[0].length();

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future);
        future.actionGet();

        assertThat(compoundFiles.size(), equalTo(1));

        translogReplicator.add(shardId, serialized[1], 1, new Translog.Location(0, currentLocation, serialized[1].length()));
        currentLocation += serialized[1].length();

        PlainActionFuture<Void> future2 = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future2);
        future2.actionGet();

        assertThat(compoundFiles.size(), equalTo(2));

        translogReplicator.add(shardId, serialized[3], 3, new Translog.Location(0, currentLocation, serialized[3].length()));
        currentLocation += serialized[3].length();
        Translog.Location finalLocation = new Translog.Location(0, currentLocation, serialized[2].length());
        translogReplicator.add(shardId, serialized[2], 2, finalLocation);

        PlainActionFuture<Void> future3 = new PlainActionFuture<>();
        translogReplicator.syncAll(shardId, future3);
        future3.actionGet();

        assertThat(compoundFiles.size(), equalTo(Math.toIntExact(translogReplicator.getMaxUploadedFile() + 1)));

        compoundFiles.set(1, null);

        assertTranslogContains(objectStoreService.getTranslogBlobContainer(), shardId, operations[0]);
    }

    public void testClosedShardSyncTriggersListener() throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);

        ObjectStoreService objectStoreService = mockObjectStoreService(new ArrayList<>());
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            false,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        if (randomBoolean()) {
            translogReplicator.syncAll(shardId, future);
        } else {
            translogReplicator.sync(shardId, new Translog.Location(0, 0, 0), future);
        }

        expectThrows(AlreadyClosedException.class, future::actionGet);
    }

    public void testListenerFailedWhenProjectMarkedForDeletion() throws IOException {
        Index index = new Index("name", "test-uuid");
        ShardId shardId = new ShardId(index, 0);
        long primaryTerm = randomLongBetween(0, 10);

        ArrayList<BytesReference> compoundFiles = new ArrayList<>();
        ObjectStoreService objectStoreService = mockObjectStoreService(compoundFiles);

        ClusterState clusterState = buildClusterStateWithProjectMarkedForDeletion(index, primaryTerm);
        StatelessClusterConsistencyService consistencyService = mockConsistencyService();
        when(consistencyService.state()).thenReturn(clusterState);

        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            getSettings(),
            objectStoreService,
            consistencyService,
            true,
            (sId) -> primaryTerm
        );
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Operation[] operations = generateRandomOperations(1);
        Translog.Serialized[] serialized = serializeOperations(operations);
        Translog.Location location = new Translog.Location(0, 0, serialized[0].length());
        translogReplicator.add(shardId, serialized[0], 0, location);

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, location, future);

        ResourceNotFoundException ex = expectThrows(ResourceNotFoundException.class, future::actionGet);
        assertThat(ex.getMessage(), containsString("marked for deletion"));
    }

    public void testSlowTranslogUploadIsHedged() throws Exception {
        CountDownLatch firstUploadHangs = new CountDownLatch(1);
        AtomicInteger uploads = new AtomicInteger();
        ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
        when(objectStoreService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        doAnswer(invocation -> {
            // we do `incrementAndGet` (and set `firstUpload`) before the `run` to guarantee that it's not the test thread that
            // waits on the `firstUploadHangs` latch below but the normal (i.e., non-hedged) upload
            final boolean firstUpload = uploads.incrementAndGet() == 1;
            invocation.<Runnable>getArgument(3).run(); // as in ObjectStoreService, signal that the upload is about to start
            if (firstUpload) {
                safeAwait(firstUploadHangs); // hang the first upload so that the hedge completes the upload
            }
            invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            return null;
        }).when(objectStoreService).uploadTranslogFile(any(), any(), any(), any(), any());

        // hedge uploads are disabled by default, so enable them explicitly
        TimeValue hedgeDelay = TimeValue.timeValueSeconds(2);
        // capture the hedge instead of scheduling it at an arbitrary point in time, so we can fire the hedge when we want it to
        AtomicReference<Runnable> hedge = new AtomicReference<>();

        // we build a new thread pool so we terminate the previously-constructed one
        ThreadPool.terminate(threadPool, 10L, TimeUnit.SECONDS);
        Settings nodeSettings = Settings.builder()
            .put("node.name", TranslogReplicatorTests.class.getSimpleName())
            .put(TranslogReplicator.UPLOAD_HEDGE_DELAY_SETTING.getKey(), hedgeDelay)
            .build();
        threadPool = new ThreadPool(
            new ThreadContext(nodeSettings),
            nodeSettings,
            MeterRegistry.NOOP,
            new DefaultBuiltInExecutorBuilders()
        ) {
            @Override
            public Scheduler.ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                if (delay.millis() == hedgeDelay.millis()) {
                    assertTrue("only one hedge upload per translog upload", hedge.compareAndSet(null, command));
                    return mock(Scheduler.ScheduledCancellable.class);
                }
                return super.schedule(command, delay, executor);
            }
        };
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        try {
            AtomicReference<TranslogReplicator.UploadTranslogTask> uploadTranslogTask = new AtomicReference<>();
            PlainActionFuture<Void> future = syncOneOperation(
                nodeSettings,
                objectStoreService,
                meterRegistry,
                task -> assertTrue("only one upload task expected", uploadTranslogTask.compareAndSet(null, task)),
                unused -> {}
            );
            assertFalse(future.isDone()); // first upload is hanging
            assertBusy(() -> assertNotNull(hedge.get()), 10L, TimeUnit.SECONDS); // make sure we scheduled the hedge
            assertFalse(uploadTranslogTask.get().isUploaded()); // upload task is still ongoing
            hedge.get().run(); // run the hedge, which will complete the sync
            safeGet(future);
            assertThat(uploads.get(), equalTo(2)); // both uploads were attempted

            // hedge completed the upload, and now the single upload task has completed and because the task is set to uploaded in
            // `markUploadFinished` after the task has completed, we can indirectly deduce that we have NO more retries
            assertTrue(uploadTranslogTask.get().isUploaded());

            // hedge was fired
            assertThat(
                meterRegistry.getRecorder()
                    .getMeasurements(InstrumentType.LONG_COUNTER, TranslogReplicator.TRANSLOG_UPLOAD_HEDGES_TOTAL)
                    .stream()
                    .map(Measurement::getLong)
                    .reduce(0L, Long::sum),
                equalTo(1L)
            );

            // hedge won
            assertThat(
                meterRegistry.getRecorder()
                    .getMeasurements(InstrumentType.LONG_COUNTER, TranslogReplicator.TRANSLOG_UPLOAD_HEDGES_WON_TOTAL)
                    .stream()
                    .map(Measurement::getLong)
                    .reduce(0L, Long::sum),
                equalTo(1L)
            );

        } finally {
            firstUploadHangs.countDown();
        }
    }

    public void testFastTranslogUploadIsNotHedged() throws Exception {
        AtomicInteger uploads = new AtomicInteger();
        ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
        when(objectStoreService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        doAnswer(invocation -> {
            invocation.<Runnable>getArgument(3).run(); // as in ObjectStoreService, signal that the upload is about to start
            uploads.incrementAndGet();
            invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            return null;
        }).when(objectStoreService).uploadTranslogFile(any(), any(), any(), any(), any());

        // hedge uploads are disabled by default, so enable them explicitly
        TimeValue hedgeDelay = TimeValue.timeValueSeconds(2);
        // capture the hedge instead of scheduling it, so we can fire the hedge when we want it to
        AtomicReference<Runnable> hedge = new AtomicReference<>();

        // we build a new thread pool so we terminate the previously-constructed one
        ThreadPool.terminate(threadPool, 10L, TimeUnit.SECONDS);
        Settings nodeSettings = Settings.builder()
            .put("node.name", TranslogReplicatorTests.class.getSimpleName())
            .put(TranslogReplicator.UPLOAD_HEDGE_DELAY_SETTING.getKey(), hedgeDelay)
            .build();
        threadPool = new ThreadPool(
            new ThreadContext(nodeSettings),
            nodeSettings,
            MeterRegistry.NOOP,
            new DefaultBuiltInExecutorBuilders()
        ) {
            @Override
            public Scheduler.ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                if (delay.millis() == hedgeDelay.millis()) {
                    assertTrue("only one hedge upload per translog upload", hedge.compareAndSet(null, command));
                    return mock(Scheduler.ScheduledCancellable.class);
                }
                return super.schedule(command, delay, executor);
            }
        };
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        PlainActionFuture<Void> future = syncOneOperation(nodeSettings, objectStoreService, meterRegistry, unused -> {}, unused -> {});
        safeGet(future);
        assertThat(uploads.get(), equalTo(1)); // only the first upload

        assertBusy(() -> assertNotNull(hedge.get()), 10L, TimeUnit.SECONDS); // make sure we scheduled the hedge
        hedge.get().run(); // a hedge firing after the upload completed is a no-op

        // hedge did not win
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_COUNTER, TranslogReplicator.TRANSLOG_UPLOAD_HEDGES_WON_TOTAL)
                .stream()
                .map(Measurement::getLong)
                .reduce(0L, Long::sum),
            equalTo(0L)
        );

        // hedge did not issue an upload
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_COUNTER, TranslogReplicator.TRANSLOG_UPLOAD_HEDGES_TOTAL)
                .stream()
                .map(Measurement::getLong)
                .reduce(0L, Long::sum),
            equalTo(0L)
        );

        assertThat(uploads.get(), equalTo(1));
    }

    public void testConsistencyCheckDurationIsRecorded() throws Exception {
        ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
        when(objectStoreService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        doAnswer(invocation -> {
            invocation.<Runnable>getArgument(3).run();
            invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            return null;
        }).when(objectStoreService).uploadTranslogFile(any(), any(), any(), any(), any());

        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        safeGet(syncOneOperation(Settings.EMPTY, objectStoreService, meterRegistry, unused -> {}, unused -> {}));

        // the sync listener is completed only after the consistency check finished, which is when its duration is recorded
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_HISTOGRAM, TranslogReplicator.TRANSLOG_UPLOAD_CONSISTENCY_CHECK_DURATION_HISTOGRAM)
                .size(),
            equalTo(1)
        );
    }

    // test that when one of the two uploads (normal or hedge) has completed the upload the translog file is not yet deleted while the other
    // upload is still ongoing, but is deleted once both have finished
    public void testTranslogFileIsDeletedOnlyAfterBothUploadsComplete() throws Exception {
        CountDownLatch firstUploadHangs = new CountDownLatch(1);
        CountDownLatch hedgeUploadHangs = new CountDownLatch(1);
        AtomicInteger uploads = new AtomicInteger();
        ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
        when(objectStoreService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        doAnswer(invocation -> {
            invocation.<Runnable>getArgument(3).run(); // as in ObjectStoreService, signal that the upload is about to start
            safeAwait(uploads.incrementAndGet() == 1 ? firstUploadHangs : hedgeUploadHangs);
            invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            return null;
        }).when(objectStoreService).uploadTranslogFile(any(), any(), any(), any(), any());

        // hedge uploads are disabled by default, so enable them explicitly
        TimeValue hedgeDelay = TimeValue.timeValueSeconds(2);
        // capture the hedge instead of scheduling it, so we can fire the hedge when we want it to
        AtomicReference<Runnable> hedge = new AtomicReference<>();

        // we build a new thread pool so we terminate the previously-constructed one
        ThreadPool.terminate(threadPool, 10L, TimeUnit.SECONDS);
        Settings nodeSettings = Settings.builder()
            .put("node.name", TranslogReplicatorTests.class.getSimpleName())
            .put(TranslogReplicator.UPLOAD_HEDGE_DELAY_SETTING.getKey(), hedgeDelay)
            .build();
        threadPool = new ThreadPool(
            new ThreadContext(nodeSettings),
            nodeSettings,
            MeterRegistry.NOOP,
            new DefaultBuiltInExecutorBuilders()
        ) {
            @Override
            public Scheduler.ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                if (delay.millis() == hedgeDelay.millis()) {
                    assertTrue("only one hedge upload per translog upload", hedge.compareAndSet(null, command));
                    return mock(Scheduler.ScheduledCancellable.class);
                }
                return super.schedule(command, delay, executor);
            }
        };
        try {
            AtomicReference<TranslogReplicator> translogReplicator = new AtomicReference<>();
            PlainActionFuture<Void> future = syncOneOperation(
                nodeSettings,
                objectStoreService,
                new RecordingMeterRegistry(),
                unused -> {},
                translogReplicator::set
            );
            assertBusy(() -> assertNotNull(hedge.get()), 10L, TimeUnit.SECONDS); // make sure we scheduled the hedge
            // fire the hedge on another thread as its upload hangs as well; now both uploads are in flight
            threadPool.generic().execute(hedge.get());
            assertBusy(() -> assertThat(uploads.get(), equalTo(2)), 10L, TimeUnit.SECONDS);

            boolean hedgeWins = randomBoolean();
            (hedgeWins ? hedgeUploadHangs : firstUploadHangs).countDown(); // the winner completes the upload
            safeGet(future);

            // the shard releases the translog file, as if it committed past it
            long translogStartFile = translogReplicator.get().getMaxUploadedFile() + 1;
            translogReplicator.get().markShardCommitUploaded(new ShardId(new Index("name", "uuid"), 0), translogStartFile);
            // but the losing upload is still in flight and references the translog file, so the file must not be deleted yet
            assertThat(translogReplicator.get().getActiveTranslogFiles().size(), equalTo(1));
            verify(objectStoreService, never()).asyncDeleteTranslogFile(any());

            // the losing upload completes, releasing the last reference to the translog file, which gets deleted
            (hedgeWins ? firstUploadHangs : hedgeUploadHangs).countDown();
            assertBusy(() -> {
                assertThat(translogReplicator.get().getActiveTranslogFiles().size(), equalTo(0));
                verify(objectStoreService).asyncDeleteTranslogFile(any());
            });
        } finally {
            firstUploadHangs.countDown();
            hedgeUploadHangs.countDown();
        }
    }

    private PlainActionFuture<Void> syncOneOperation(
        Settings settings,
        ObjectStoreService objectStoreService,
        RecordingMeterRegistry meterRegistry,
        Consumer<TranslogReplicator.UploadTranslogTask> onUploadTranslogTaskCreated,
        Consumer<TranslogReplicator> onTranslogReplicatorCreated
    ) throws IOException {
        ShardId shardId = new ShardId(new Index("name", "uuid"), 0);
        long primaryTerm = randomLongBetween(0, 10);
        TranslogReplicator translogReplicator = new TranslogReplicator(
            threadPool,
            settings,
            objectStoreService,
            mockConsistencyService(),
            false,
            (sId) -> primaryTerm,
            meterRegistry
        ) {
            @Override
            protected UploadTranslogTask createUploadTask(CompoundTranslog translog) {
                UploadTranslogTask task = super.createUploadTask(translog);
                onUploadTranslogTaskCreated.accept(task);
                return task;
            }
        };
        onTranslogReplicatorCreated.accept(translogReplicator);
        translogReplicator.doStart();
        translogReplicator.register(shardId, primaryTerm, seqNo -> {});

        Translog.Serialized[] serialized = serializeOperations(generateRandomOperations(1));
        Translog.Location location = new Translog.Location(0, 0, serialized[0].length());
        translogReplicator.add(shardId, serialized[0], 0, location);
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        translogReplicator.sync(shardId, location, future);
        return future;
    }

    private static ClusterState buildClusterStateWithProjectMarkedForDeletion(Index index, long primaryTerm) {
        ProjectId projectId = ProjectId.fromId("test-project");
        IndexMetadata indexMetadata = IndexMetadata.builder(index.getName())
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID())
            )
            .primaryTerm(0, primaryTerm)
            .build();

        Metadata metadata = Metadata.builder().put(ProjectMetadata.builder(projectId).put(indexMetadata, false)).build();

        ProjectStateRegistry registry = ProjectStateRegistry.builder()
            .putProjectSettings(projectId, Settings.EMPTY)
            .markProjectForDeletion(projectId)
            .build();

        return ClusterState.builder(ClusterName.DEFAULT).metadata(metadata).putCustom(ProjectStateRegistry.TYPE, registry).build();
    }

    private static Translog.Operation[] generateRandomOperations(int numOps) {
        final Translog.Operation[] operations = new Translog.Operation[numOps];
        for (int i = 0; i < numOps; i++) {
            operations[i] = generateOperation(i);
        }
        return operations;
    }

    private static Translog.Serialized[] serializeOperations(Translog.Operation[] operations) throws IOException {
        Translog.Serialized[] serialized = new Translog.Serialized[operations.length];
        for (int i = 0; i < operations.length; i++) {
            Translog.Operation operation = operations[i];
            try (RecyclerBytesStreamOutput out = new RecyclerBytesStreamOutput(new Recycler<>() {
                @Override
                public V<BytesRef> obtain() {
                    BytesRef ref = new BytesRef(new byte[128]);
                    return new V<>() {
                        @Override
                        public BytesRef v() {
                            return ref;
                        }

                        @Override
                        public boolean isRecycled() {
                            return false;
                        }

                        @Override
                        public void close() {}
                    };
                }

                @Override
                public int pageSize() {
                    return 128;
                }
            })) {
                Translog.writeHeaderWithSize(out, operation);
                final BytesReference header = out.bytes();
                serialized[i] = Translog.Serialized.create(
                    header,
                    operation instanceof Translog.Index index ? index.source() : null,
                    new CRC32()
                );
            }
        }
        return serialized;
    }

    private static BytesReference getBytes(BytesReference reference) throws IOException {
        try (BytesStreamOutput bytesStreamOutput = new BytesStreamOutput()) {
            reference.writeTo(bytesStreamOutput);
            return bytesStreamOutput.bytes();
        }
    }

    private ObjectStoreService mockObjectStoreService(ArrayList<BytesReference> compoundFiles) throws IOException {
        return mockObjectStoreService(compoundFiles, new AtomicReference<>(new CountDownLatch(0)));
    }

    private ObjectStoreService mockObjectStoreService(
        ArrayList<BytesReference> compoundFiles,
        AtomicReference<CountDownLatch> uploadBlocker
    ) throws IOException {
        ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
        when(objectStoreService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        doAnswer(invocation -> {
            uploadBlocker.get().await();
            compoundFiles.add(getBytes(invocation.getArgument(1)));
            invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            return null;
        }).when(objectStoreService).uploadTranslogFile(any(), any(), any(), any(), any());

        BlobContainer blobContainer = mock(BlobContainer.class);
        doAnswer(invocation -> {
            var map = new LinkedHashMap<String, BlobMetadata>();
            for (int i = 0; i < compoundFiles.size(); i++) {
                String filename = Strings.format("%019d", i);
                if (compoundFiles.get(i) != null) {
                    map.put(filename, new BlobMetadata(filename, compoundFiles.get(i).length()));
                }
            }
            return map;
        }).when(blobContainer).listBlobs(OperationPurpose.TRANSLOG);
        doAnswer(invocation -> {
            String filename = invocation.getArgument(1);
            int index = Integer.parseInt(filename);
            return compoundFiles.get(index).streamInput();
        }).when(blobContainer).readBlob(eq(OperationPurpose.TRANSLOG), any());
        doReturn(blobContainer).when(objectStoreService).getTranslogBlobContainer();

        return objectStoreService;
    }

    private StatelessClusterConsistencyService mockConsistencyService() {
        StatelessClusterConsistencyService consistencyService = mock(StatelessClusterConsistencyService.class);
        doAnswer(invocation -> {
            ActionListener<Void> listener = invocation.getArgument(0);
            listener.onResponse(null);
            return null;
        }).when(consistencyService).ensureClusterStateConsistentWithRootBlob(any(), any());
        doAnswer(invocation -> {
            ActionListener<Void> listener = invocation.getArgument(0);
            listener.onResponse(null);
            return null;
        }).when(consistencyService).delayedEnsureClusterStateConsistentWithRootBlob(any());
        when(consistencyService.state()).thenReturn(ClusterState.EMPTY_STATE);
        return consistencyService;
    }

    private static Map<InstrumentType, List<String>> metricsByType = Map.of(
        InstrumentType.LONG_COUNTER,
        List.of(TRANSLOG_OPERATIONS_TOTAL_METRIC, TRANSLOG_OPERATIONS_SIZE_METRIC, TRANSLOG_FILES_TOTAL_METRIC, TRANSLOG_FILES_SIZE_METRIC),
        InstrumentType.LONG_HISTOGRAM,
        List.of(TRANSLOG_REPLAY_TIME_METRIC, TRANSLOG_FILES_NETWORK_TIME_METRIC)
    );

    private static void assertTranslogContains(
        final BlobContainer blobContainer,
        final ShardId shardId,
        final long fromSeqNo,
        final long toSeqNo,
        final long translogRecoveryStartFile,
        final BooleanSupplier isClosing,
        Translog.Operation... operations
    ) throws IOException {
        var recordingMeterRegistry = new RecordingMeterRegistry();
        try (
            var reader = new TranslogReplicatorReader(
                blobContainer,
                shardId,
                fromSeqNo,
                toSeqNo,
                translogRecoveryStartFile,
                isClosing,
                new TranslogRecoveryMetrics(recordingMeterRegistry)
            )
        ) {
            for (Translog.Operation value : operations) {
                Translog.Operation operation = reader.next();
                assertThat("Reader does not have a next operation", operation, notNullValue());
                assertThat("Next operation is not equal to expected operation", operation, equalTo(value));
            }
            assertThat("Reader has unexpected extra entries", reader.next(), equalTo(null));
        }
        // check that all expected metrics are emitted. Do not assert their values
        // because some metrics depend on system timer and cannot be reliably asserted
        metricsByType.forEach((type, metrics) -> metrics.forEach(metric -> assertMetricsEmitted(recordingMeterRegistry, type, metric)));
    }

    private static void assertTranslogContains(BlobContainer blobContainer, ShardId shardId, Translog.Operation... operations)
        throws IOException {
        assertTranslogContains(blobContainer, shardId, 0, Long.MAX_VALUE, 0, () -> false, operations);
    }

    private static void assertMetricsEmitted(RecordingMeterRegistry recordingMeterRegistry, InstrumentType type, String name) {
        var measurements = recordingMeterRegistry.getRecorder().getMeasurements(type, name);
        var expected = switch (name) {
            case TRANSLOG_OPERATIONS_TOTAL_METRIC -> 3; // index, delete, noop
            case TRANSLOG_FILES_TOTAL_METRIC, TRANSLOG_FILES_SIZE_METRIC -> 2;  // referenced and unreferenced translog files
            default -> 1;
        };
        assertThat("Metric " + name + " was not emitted", measurements.size(), equalTo(expected));
    }
}
