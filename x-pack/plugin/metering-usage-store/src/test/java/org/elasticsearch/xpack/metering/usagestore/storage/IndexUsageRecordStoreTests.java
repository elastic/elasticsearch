/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.storage;

import org.apache.logging.log4j.Level;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.shard.IllegalIndexShardStateException;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentLocation;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;
import org.junit.After;
import org.junit.Before;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class IndexUsageRecordStoreTests extends ESTestCase {

    private static final String CLUSTER_UUID = "test-cluster-uuid";

    private ThreadPool threadPool;
    private ClusterService clusterService;

    @Before
    public void createClusterService() {
        threadPool = new TestThreadPool(getTestName());
        clusterService = ClusterServiceUtils.createClusterService(threadPool);
    }

    @After
    public void stopClusterService() {
        clusterService.close();
        terminate(threadPool);
    }

    /** Nothing is written until the cluster UUID is committed: every record is stamped with it. */
    public void testNotReadyUntilTheClusterUuidIsCommitted() {
        BulkStubClient client = new BulkStubClient(threadPool, IndexUsageRecordStoreTests::allStored);
        IndexUsageRecordStore store = new IndexUsageRecordStore(client, clusterService);
        assertThat(store.ready(), is(false));

        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> write(store, records(1)));
        assertThat(e.status(), equalTo(RestStatus.SERVICE_UNAVAILABLE));
        assertThat(client.bulkRequest, nullValue());

        // a state with an uncommitted UUID, as while the first master election is still running, keeps the gate closed
        publishClusterUuid(false);
        assertThat(store.ready(), is(false));

        publishClusterUuid(true);
        assertThat(store.ready(), is(true));
        write(store, records(1));
        assertThat(client.bulkRequest, notNullValue());
    }

    /** An empty batch is success without a bulk: TransportStoreUsageAction can pass one after dropping all violations. */
    public void testAnEmptyBatchIsSuccessWithoutABulk() {
        BulkStubClient client = new BulkStubClient(threadPool, IndexUsageRecordStoreTests::allStored);
        write(readyStore(client), List.of());
        assertThat(client.bulkRequest, nullValue());
    }

    /** One bulk of creates per batch: dedupe by {@code _id}, explicit timeout, the committed cluster UUID on every record. */
    public void testWritesOneBulkOfCreates() {
        BulkStubClient client = new BulkStubClient(threadPool, IndexUsageRecordStoreTests::allStored);
        IndexUsageRecordStore store = readyStore(client);

        Instant timestamp = Instant.parse("2026-12-21T10:15:30.123Z");
        write(
            store,
            List.of(
                new StoreUsageAction.UsageRecord("wf-1", timestamp, "workflows", "managed", 3),
                new StoreUsageAction.UsageRecord("ab-1", timestamp, "agent_builder", null, 7)
            )
        );

        BulkRequest bulk = client.bulkRequest;
        assertThat(bulk.timeout(), equalTo(IndexUsageRecordStore.WRITE_TIMEOUT));
        assertThat(bulk.numberOfActions(), equalTo(2));
        for (DocWriteRequest<?> request : bulk.requests()) {
            assertThat(request.index(), equalTo(StoreUsageAction.USAGE_INDEX));
            assertThat(request.opType(), equalTo(DocWriteRequest.OpType.CREATE));
        }
        IndexRequest first = (IndexRequest) bulk.requests().get(0);
        assertThat(first.id(), equalTo("wf-1"));
        assertThat(
            first.sourceAsMap(),
            equalTo(
                Map.of(
                    UsageStoreIndex.USAGE_TYPE_FIELD,
                    "workflows",
                    UsageStoreIndex.SUB_TYPE_FIELD,
                    "managed",
                    UsageStoreIndex.USAGE_TIMESTAMP_FIELD,
                    timestamp.toEpochMilli(),
                    UsageStoreIndex.QUANTITY_FIELD,
                    3,
                    UsageStoreIndex.INSTANCE_GROUP_ID_FIELD,
                    CLUSTER_UUID
                )
            )
        );
        // a record without a sub-type is stored without the field: not "", not null
        IndexRequest second = (IndexRequest) bulk.requests().get(1);
        assertThat(second.id(), equalTo("ab-1"));
        assertThat(
            second.sourceAsMap(),
            equalTo(
                Map.of(
                    UsageStoreIndex.USAGE_TYPE_FIELD,
                    "agent_builder",
                    UsageStoreIndex.USAGE_TIMESTAMP_FIELD,
                    timestamp.toEpochMilli(),
                    UsageStoreIndex.QUANTITY_FIELD,
                    7,
                    UsageStoreIndex.INSTANCE_GROUP_ID_FIELD,
                    CLUSTER_UUID
                )
            )
        );
    }

    /** A resent record that is already stored fails its create with 409, which is success: writes are idempotent. */
    public void testADuplicateIsSuccess() {
        BulkStubClient client = new BulkStubClient(
            threadPool,
            bulk -> response(
                stored(0, "id-0"),
                failed(1, "id-1", new VersionConflictEngineException(shardId(), "id-1", "document already exists"))
            )
        );
        write(readyStore(client), records(2));
    }

    /** Any retryable item failure fails the whole batch as retryable, whatever the other items did. */
    public void testARetryableItemFailureFailsTheBatch() {
        List<Exception> retryableCauses = List.of(
            new EsRejectedExecutionException("write queue is full"), // 429
            new ElasticsearchException("internal failure"), // 500
            new ClusterBlockException(Set.of(Metadata.CLUSTER_READ_ONLY_BLOCK)), // the global read-only block is 403
            new ClusterBlockException(Set.of(IndexMetadata.INDEX_READ_ONLY_ALLOW_DELETE_BLOCK)), // the flood-stage disk block is 429
            new IndexNotFoundException(StoreUsageAction.USAGE_INDEX), // a feature reset racing the bulk (404)
            // shard recovering/relocating: also 404, only retryable via isShardNotAvailableException
            new IllegalIndexShardStateException(shardId(), IndexShardState.RECOVERING, "shard not ready")
        );
        for (Exception cause : retryableCauses) {
            BulkStubClient client = new BulkStubClient(threadPool, bulk -> response(stored(0, "id-0"), failed(1, "id-1", cause)));
            IndexUsageRecordStore store = readyStore(client);
            ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> write(store, records(2)));
            assertThat(e.status(), equalTo(RestStatus.TOO_MANY_REQUESTS));
            assertThat(e.getCause(), sameInstance(cause));
        }
    }

    public void testAFailedBulkFailsTheBatch() {
        RuntimeException failure = new RuntimeException("simulated");
        BulkStubClient client = new BulkStubClient(threadPool, failure);
        IndexUsageRecordStore store = readyStore(client);
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> write(store, records(1)));
        assertThat(e.status(), equalTo(RestStatus.TOO_MANY_REQUESTS));
        assertThat(e.getCause(), sameInstance(failure));
    }

    /** A permanent item failure (mapping, security) is a store bug: dropped and counted into one WARN per batch, and still success. */
    public void testAPermanentItemFailureIsDroppedWithOneWarnPerBatch() {
        BulkStubClient client = new BulkStubClient(
            threadPool,
            bulk -> response(
                failed(0, "wf-0", new DocumentParsingException(XContentLocation.UNKNOWN, "failed to parse field [quantity]")),
                stored(1, "wf-1"),
                failed(2, "wf-2", new DocumentParsingException(XContentLocation.UNKNOWN, "failed to parse field [quantity]")),
                failed(3, "ab-3", new ElasticsearchStatusException("unauthorized", RestStatus.FORBIDDEN))
            )
        );
        IndexUsageRecordStore store = readyStore(client);
        List<StoreUsageAction.UsageRecord> records = List.of(
            new StoreUsageAction.UsageRecord("wf-0", Instant.now(), "workflows", null, 1),
            new StoreUsageAction.UsageRecord("wf-1", Instant.now(), "workflows", null, 1),
            new StoreUsageAction.UsageRecord("wf-2", Instant.now(), "workflows", "managed", 1),
            new StoreUsageAction.UsageRecord("ab-3", Instant.now(), "agent_builder", null, 1)
        );
        try (MockLog mockLog = MockLog.capture(IndexUsageRecordStore.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "one WARN per batch with the count per usage type and reason",
                    IndexUsageRecordStore.class.getCanonicalName(),
                    Level.WARN,
                    "dropped [3] of [4] usage records that the usage store rejected: "
                        + "{agent_builder={ElasticsearchStatusException=1}, workflows={DocumentParsingException=2}}; "
                        + "first failure: [*failed to parse field [quantity]*]"
                )
            );
            write(store, records);
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** A retryable failure still fails a batch that also had drops; the resend logs the dropped records again. */
    public void testARetryableFailureWinsOverADrop() {
        BulkStubClient client = new BulkStubClient(
            threadPool,
            bulk -> response(
                failed(0, "id-0", new DocumentParsingException(XContentLocation.UNKNOWN, "failed to parse")),
                failed(1, "id-1", new EsRejectedExecutionException("write queue is full"))
            )
        );
        IndexUsageRecordStore store = readyStore(client);
        try (MockLog mockLog = MockLog.capture(IndexUsageRecordStore.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "the drop is logged even though the batch fails",
                    IndexUsageRecordStore.class.getCanonicalName(),
                    Level.WARN,
                    "dropped [1] of [2] usage records*"
                )
            );
            ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> write(store, records(2)));
            assertThat(e.status(), equalTo(RestStatus.TOO_MANY_REQUESTS));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** Creates a store whose readiness gate is open: the listener only sees states published after it registers. */
    private IndexUsageRecordStore readyStore(NoOpClient client) {
        IndexUsageRecordStore store = new IndexUsageRecordStore(client, clusterService);
        publishClusterUuid(true);
        assertThat(store.ready(), is(true));
        return store;
    }

    private void publishClusterUuid(boolean committed) {
        ClusterState state = clusterService.state();
        ClusterServiceUtils.setState(
            clusterService,
            ClusterState.builder(state)
                .version(state.version() + 1)
                .metadata(Metadata.builder(state.metadata()).clusterUUID(CLUSTER_UUID).clusterUUIDCommitted(committed))
                .build()
        );
    }

    private static void write(IndexUsageRecordStore store, List<StoreUsageAction.UsageRecord> records) {
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        store.write(records, future);
        future.actionGet(SAFE_AWAIT_TIMEOUT);
    }

    private static List<StoreUsageAction.UsageRecord> records(int count) {
        return IntStream.range(0, count)
            .mapToObj(i -> new StoreUsageAction.UsageRecord("id-" + i, Instant.now(), "workflows", null, i))
            .toList();
    }

    private static BulkResponse allStored(BulkRequest bulk) {
        BulkItemResponse[] items = new BulkItemResponse[bulk.numberOfActions()];
        for (int i = 0; i < items.length; i++) {
            items[i] = stored(i, bulk.requests().get(i).id());
        }
        return new BulkResponse(items, 1);
    }

    private static BulkResponse response(BulkItemResponse... items) {
        return new BulkResponse(items, 1);
    }

    private static BulkItemResponse stored(int slot, String id) {
        return BulkItemResponse.success(slot, DocWriteRequest.OpType.CREATE, new IndexResponse(shardId(), id, 1, 1, 1, true));
    }

    private static BulkItemResponse failed(int slot, String id, Exception cause) {
        return BulkItemResponse.failure(
            slot,
            DocWriteRequest.OpType.CREATE,
            new BulkItemResponse.Failure(StoreUsageAction.USAGE_INDEX, id, cause)
        );
    }

    private static ShardId shardId() {
        return new ShardId(StoreUsageAction.USAGE_INDEX, "_na_", 0);
    }

    /**
     * Captures the store's bulk request and answers it with a canned response or failure. A stub as a real node or a mocked
     * {@code TransportBulkAction} would obscure what is under test: the store's request building and outcome mapping.
     */
    private static class BulkStubClient extends NoOpClient {
        private final Function<BulkRequest, BulkResponse> responder;
        private final Exception failure;
        private BulkRequest bulkRequest;

        BulkStubClient(ThreadPool threadPool, Function<BulkRequest, BulkResponse> responder) {
            super(threadPool);
            this.responder = responder;
            this.failure = null;
        }

        BulkStubClient(ThreadPool threadPool, Exception failure) {
            super(threadPool);
            this.responder = null;
            this.failure = failure;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            assertThat("the store writes with the metering origin", currentOrigin(), equalTo(StoreUsageAction.METERING_ORIGIN));
            assertThat(request, instanceOf(BulkRequest.class));
            bulkRequest = (BulkRequest) request;
            if (failure != null) {
                listener.onFailure(failure);
            } else {
                listener.onResponse((Response) responder.apply(bulkRequest));
            }
        }

        private String currentOrigin() {
            return threadPool().getThreadContext().getTransient(ThreadContext.ACTION_ORIGIN_TRANSIENT_NAME);
        }
    }
}
