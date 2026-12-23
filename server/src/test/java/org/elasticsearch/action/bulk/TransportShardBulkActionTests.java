/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.logging.log4j.Level;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.LatchedActionListener;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.WriteRequest.RefreshPolicy;
import org.elasticsearch.action.support.replication.TransportWriteAction.WritePrimaryResult;
import org.elasticsearch.action.update.UpdateHelper;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.action.update.UpdateResponse;
import org.elasticsearch.client.internal.Requests;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProcessClusterEventTimeoutException;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.lucene.uid.Versions;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.index.bulk.stats.BulkStats;
import org.elasticsearch.index.bulk.stats.ShardBulkStats;
import org.elasticsearch.index.engine.DocIdSeqNoAndSource;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.DynamicMappingUpdate;
import org.elasticsearch.index.mapper.MapperException;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.Mapping;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardTestCase;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.plugins.internal.DocumentParsingProvider;
import org.elasticsearch.plugins.internal.XContentMeteringParserDecorator;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.threadpool.ThreadPool.Names;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.mockito.MockingDetails;
import org.mockito.Mockito;
import org.mockito.stubbing.Stubbing;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.ObjLongConsumer;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.Matchers.arrayWithSize;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TransportShardBulkActionTests extends IndexShardTestCase {

    private static final ActionListener<Void> ASSERTING_DONE_LISTENER = ActionTestUtils.assertNoFailureListener(r -> {});

    private final ShardId shardId = new ShardId("index", "_na_", 0);
    private final Settings idxSettings = indexSettings(IndexVersion.current(), 1, 0).build();

    private final Settings pressureSettings = Settings.builder()
        .put(IndexingPressure.MAX_COORDINATING_BYTES.getKey(), "10KB")
        .put(IndexingPressure.MAX_PRIMARY_BYTES.getKey(), "12KB")
        .put(IndexingPressure.MAX_REPLICA_BYTES.getKey(), "15KB")
        .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK.getKey(), "8KB")
        .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK_SIZE.getKey(), "1KB")
        .put(IndexingPressure.SPLIT_BULK_HIGH_WATERMARK.getKey(), "9KB")
        .put(IndexingPressure.SPLIT_BULK_HIGH_WATERMARK_SIZE.getKey(), "128B")
        .put(IndexingPressure.MAX_OPERATION_SIZE.getKey(), "128B")
        .build();

    private IndexMetadata indexMetadata(String mapping) {
        IndexMetadata.Builder builder = IndexMetadata.builder("index").settings(idxSettings).primaryTerm(0, 1);
        if (mapping != null) {
            builder.putMapping(mapping);
        }
        return builder.build();
    }

    private IndexMetadata indexMetadata() {
        return indexMetadata("""
            {
              "properties": {
                "foo": {
                  "type": "text",
                  "fields": {
                    "keyword": {
                      "type": "keyword",
                      "ignore_above": 256
                    }
                  }
                }
              }
            }""");
    }

    public void testExecuteBulkIndexRequest() throws Exception {
        IndexShard shard = newStartedShard(true);

        BulkItemRequest[] items = new BulkItemRequest[1];
        boolean create = randomBoolean();
        IndexRequest writeRequest = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE).create(create);
        BulkItemRequest primaryRequest = new BulkItemRequest(0, writeRequest);
        items[0] = primaryRequest;
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        randomlySetIgnoredPrimaryResponse(primaryRequest);

        DocumentParsingProvider documentParsingProvider = mock();
        XContentMeteringParserDecorator parserDecorator = mock();
        when(documentParsingProvider.newMeteringParserDecorator()).thenReturn(parserDecorator);
        when(parserDecorator.decorate(any(), any())).then(i -> i.getArgument(0));

        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        TransportShardBulkAction.executeBulkItemRequest(
            context,
            null,
            threadPool::absoluteTimeInMillis,
            new NoopMappingUpdatePerformer(),
            (listener, mappingVersion) -> {},
            ASSERTING_DONE_LISTENER,
            documentParsingProvider,
            threadPool.executor(Names.WRITE)
        );
        assertFalse(context.hasMoreOperationsToExecute());

        // Translog should change, since there were no problems
        assertNotNull(context.getLocationToSync());

        BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();

        assertThat(primaryResponse.getItemId(), equalTo(0));
        assertThat(primaryResponse.getId(), equalTo("id"));
        assertThat(primaryResponse.getOpType(), equalTo(create ? DocWriteRequest.OpType.CREATE : DocWriteRequest.OpType.INDEX));
        assertFalse(primaryResponse.isFailed());

        // Assert that the document actually made it there
        assertDocCount(shard, 1);

        writeRequest = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE).create(true);
        primaryRequest = new BulkItemRequest(0, writeRequest);
        items[0] = primaryRequest;
        bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        randomlySetIgnoredPrimaryResponse(primaryRequest);

        BulkPrimaryExecutionContext secondContext = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        TransportShardBulkAction.executeBulkItemRequest(
            secondContext,
            null,
            threadPool::absoluteTimeInMillis,
            new ThrowingMappingUpdatePerformer(new RuntimeException("fail")),
            (listener, mappingVersion) -> {},
            ASSERTING_DONE_LISTENER,
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );
        assertFalse(context.hasMoreOperationsToExecute());

        assertNull(secondContext.getLocationToSync());

        BulkItemRequest replicaRequest = bulkShardRequest.items()[0];

        primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();

        assertThat(primaryResponse.getItemId(), equalTo(0));
        assertThat(primaryResponse.getId(), equalTo("id"));
        assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.CREATE));
        // Should be failed since the document already exists
        assertTrue(primaryResponse.isFailed());

        BulkItemResponse.Failure failure = primaryResponse.getFailure();
        assertThat(failure.getIndex(), equalTo("index"));
        assertThat(failure.getId(), equalTo("id"));
        assertThat(failure.getCause().getClass(), equalTo(VersionConflictEngineException.class));
        assertThat(failure.getCause().getMessage(), containsString("version conflict, document already exists (current version [1])"));
        assertThat(failure.getStatus(), equalTo(RestStatus.CONFLICT));

        assertThat(replicaRequest, equalTo(primaryRequest));
        verify(documentParsingProvider).newMeteringParserDecorator();
        verify(parserDecorator).decorate(any(), any());

        // Assert that the document count is still 1
        assertDocCount(shard, 1);
        closeShards(shard);
    }

    public void testExecuteBulkIndexRequestRejectsUndetectableSource() throws Exception {
        IndexShard shard = newShard(shardId, true, "n1", indexMetadata("""
            {"properties": {"id": {"type": "keyword"}, "note": {"type": "keyword"}}}"""), null);
        recoverShardFromStore(shard);

        // a YAML body without a leading --- parses, but its bytes do not show that they are YAML, so it could not be read back
        IndexRequest writeRequest = new IndexRequest("index").id("id")
            .source("id: \"1\"\nnote: \"yaml without a leading marker\"\n", XContentType.YAML);
        BulkItemRequest[] items = new BulkItemRequest[] { new BulkItemRequest(0, writeRequest) };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        TransportShardBulkAction.executeBulkItemRequest(
            context,
            null,
            threadPool::absoluteTimeInMillis,
            new NoopMappingUpdatePerformer(),
            (listener, mappingVersion) -> {},
            ASSERTING_DONE_LISTENER,
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );
        assertFalse(context.hasMoreOperationsToExecute());

        BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();
        assertTrue(primaryResponse.isFailed());
        assertThat(primaryResponse.getFailure().getStatus(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(primaryResponse.getFailure().getCause(), instanceOf(DocumentParsingException.class));
        assertThat(primaryResponse.getFailure().getMessage(), containsString("[application/yaml] cannot be detected"));
        assertDocCount(shard, 0);
        try (Translog.Snapshot snapshot = getTranslog(shard).newSnapshot()) {
            assertThat(snapshot.next(), nullValue());
        }
        closeShards(shard);
    }

    public void testSkipBulkIndexRequestIfAborted() throws Exception {
        IndexShard shard = newStartedShard(true);

        BulkItemRequest[] items = new BulkItemRequest[randomIntBetween(2, 5)];
        for (int i = 0; i < items.length; i++) {
            DocWriteRequest<IndexRequest> writeRequest = new IndexRequest("index").id("id_" + i)
                .source(Requests.INDEX_CONTENT_TYPE)
                .opType(DocWriteRequest.OpType.INDEX);
            items[i] = new BulkItemRequest(i, writeRequest);
        }
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        // Preemptively abort one of the bulk items, but allow the others to proceed
        BulkItemRequest rejectItem = randomFrom(items);
        RestStatus rejectionStatus = randomFrom(RestStatus.BAD_REQUEST, RestStatus.CONFLICT, RestStatus.FORBIDDEN, RestStatus.LOCKED);
        final ElasticsearchStatusException rejectionCause = new ElasticsearchStatusException("testing rejection", rejectionStatus);
        rejectItem.abort("index", rejectionCause);

        final CountDownLatch latch = new CountDownLatch(1);
        TransportShardBulkAction.performOnPrimary(
            bulkShardRequest,
            shard,
            null,
            threadPool::absoluteTimeInMillis,
            new NoopMappingUpdatePerformer(),
            (listener, mappingVersion) -> {},
            ActionListener.runAfter(ActionTestUtils.assertNoFailureListener(result -> {
                // since at least 1 item passed, the tran log location should exist,
                assertThat(((WritePrimaryResult<BulkShardRequest, BulkShardResponse>) result).location, notNullValue());
                // and the response should exist and match the item count
                assertThat(result.replicationResponse, notNullValue());
                assertThat(result.replicationResponse.getResponses(), arrayWithSize(items.length));

                // check each response matches the input item, including the rejection
                for (int i = 0; i < items.length; i++) {
                    BulkItemResponse response = result.replicationResponse.getResponses()[i];
                    assertThat(response.getItemId(), equalTo(i));
                    assertThat(response.getIndex(), equalTo("index"));
                    assertThat(response.getId(), equalTo("id_" + i));
                    assertThat(response.getOpType(), equalTo(DocWriteRequest.OpType.INDEX));
                    if (response.getItemId() == rejectItem.id()) {
                        assertTrue(response.isFailed());
                        assertThat(response.getFailure().getCause(), equalTo(rejectionCause));
                        assertThat(response.status(), equalTo(rejectionStatus));
                    } else {
                        assertFalse(response.isFailed());
                    }
                }

                // Check that the non-rejected updates made it to the shard
                try {
                    assertDocCount(shard, items.length - 1);
                    closeShards(shard);
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            }), latch::countDown),
            threadPool.executor(Names.WRITE)
        );

        latch.await();
    }

    public void testExecuteBulkIndexRequestWithMappingUpdates() throws Exception {

        BulkItemRequest[] items = new BulkItemRequest[1];
        DocWriteRequest<IndexRequest> writeRequest = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "foo", "bar");
        items[0] = new BulkItemRequest(0, writeRequest);
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        Engine.IndexResult mappingUpdate = new Engine.IndexResult(DynamicMappingUpdate.INITIAL, "id");
        Translog.Location resultLocation = new Translog.Location(42, 42, 42);
        Engine.IndexResult success = new FakeIndexResult(1, 1, 13, true, resultLocation, "id");

        // merged mapping source needs to be different from previous one for the master node to be invoked
        MapperService mapperService = mock(MapperService.class);
        DocumentMapper mergedDoc = mock(DocumentMapper.class);
        when(mapperService.merge(any(), any(CompressedXContent.class), any())).thenReturn(mergedDoc);
        when(mergedDoc.mappingSource()).thenReturn(CompressedXContent.fromJSON("{}"));

        IndexShard shard = mockShard(null, mapperService);
        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
            mappingUpdate
        );
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.DEFAULT);
        when(shard.routingEntry()).thenReturn(shardRouting);
        addMockCloseImplementation(shard);

        randomlySetIgnoredPrimaryResponse(items[0]);

        // Pretend the mappings haven't made it to the node yet
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        AtomicInteger updateCalled = new AtomicInteger();
        TransportShardBulkAction.executeBulkItemRequest(context, null, threadPool::absoluteTimeInMillis, (update, shardId, listener) -> {
            // There should indeed be a mapping update
            assertNotNull(update);
            updateCalled.incrementAndGet();
            listener.onResponse(null);
        },
            (listener, mappingVersion) -> listener.onResponse(null),
            ASSERTING_DONE_LISTENER,
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );
        assertTrue(context.isInitial());
        assertTrue(context.hasMoreOperationsToExecute());
        assertThat(context.getUpdateRetryCounter(), equalTo(0));

        assertThat("mappings were \"updated\" once", updateCalled.get(), equalTo(1));

        // Verify that the shard "executed" the operation once
        verify(shard, times(1)).applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean());

        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
            success
        );

        TransportShardBulkAction.executeBulkItemRequest(
            context,
            null,
            threadPool::absoluteTimeInMillis,
            (update, shardId, listener) -> fail("should not have had to update the mappings"),
            (listener, mappingVersion) -> {},
            ASSERTING_DONE_LISTENER,
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );

        // Verify that the shard "executed" the operation only once (1 for previous invocations plus
        // 1 for this execution)
        verify(shard, times(2)).applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean());

        BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();

        assertThat(primaryResponse.getItemId(), equalTo(0));
        assertThat(primaryResponse.getId(), equalTo("id"));
        assertThat(primaryResponse.getOpType(), equalTo(writeRequest.opType()));
        assertFalse(primaryResponse.isFailed());

        closeShards(shard);
    }

    public void testExecuteBulkIndexRequestWithErrorWhileUpdatingMapping() throws Exception {
        IndexShard shard = newStartedShard(true);

        BulkItemRequest[] items = new BulkItemRequest[1];
        DocWriteRequest<IndexRequest> writeRequest = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "foo", "bar");
        items[0] = new BulkItemRequest(0, writeRequest);
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        // Return an exception when trying to update the mapping, or when waiting for it to come
        RuntimeException err = new RuntimeException("some kind of exception");

        boolean errorOnWait = randomBoolean();

        randomlySetIgnoredPrimaryResponse(items[0]);

        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        final CountDownLatch latch = new CountDownLatch(1);
        TransportShardBulkAction.executeBulkItemRequest(
            context,
            null,
            threadPool::absoluteTimeInMillis,
            errorOnWait == false ? new ThrowingMappingUpdatePerformer(err) : new NoopMappingUpdatePerformer(),
            errorOnWait ? (listener, mappingVersion) -> listener.onFailure(err) : (listener, mappingVersion) -> listener.onResponse(null),
            new LatchedActionListener<>(new ActionListener<Void>() {
                @Override
                public void onResponse(Void aVoid) {}

                @Override
                public void onFailure(final Exception e) {
                    assertEquals(err, e);
                }
            }, latch),
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );
        latch.await();
        assertFalse(context.hasMoreOperationsToExecute());

        // Translog shouldn't be synced, as there were conflicting mappings
        assertThat(context.getLocationToSync(), nullValue());

        BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();

        // Since this was not a conflict failure, the primary response
        // should be filled out with the failure information
        assertThat(primaryResponse.getItemId(), equalTo(0));
        assertThat(primaryResponse.getId(), equalTo("id"));
        assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.INDEX));
        assertTrue(primaryResponse.isFailed());
        assertThat(primaryResponse.getFailureMessage(), containsString("some kind of exception"));
        BulkItemResponse.Failure failure = primaryResponse.getFailure();
        assertThat(failure.getIndex(), equalTo("index"));
        assertThat(failure.getId(), equalTo("id"));
        assertThat(failure.getCause(), equalTo(err));

        closeShards(shard);
    }

    public void testExecuteBulkDeleteRequest() throws Exception {
        IndexShard shard = newStartedShard(true);

        BulkItemRequest[] items = new BulkItemRequest[1];
        DocWriteRequest<DeleteRequest> writeRequest = new DeleteRequest("index").id("id");
        items[0] = new BulkItemRequest(0, writeRequest);
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        Translog.Location location = new Translog.Location(0, 0, 0);

        randomlySetIgnoredPrimaryResponse(items[0]);

        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        TransportShardBulkAction.executeBulkItemRequest(
            context,
            null,
            threadPool::absoluteTimeInMillis,
            new NoopMappingUpdatePerformer(),
            (listener, mappingVersion) -> {},
            ASSERTING_DONE_LISTENER,
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );
        assertFalse(context.hasMoreOperationsToExecute());

        // Translog changes, even though the document didn't exist
        assertThat(context.getLocationToSync(), not(location));

        BulkItemRequest replicaRequest = bulkShardRequest.items()[0];
        DocWriteRequest<?> replicaDeleteRequest = replicaRequest.request();
        BulkItemResponse primaryResponse = replicaRequest.getPrimaryResponse();
        DeleteResponse response = primaryResponse.getResponse();

        // Any version can be matched on replica
        assertThat(replicaDeleteRequest.version(), equalTo(Versions.MATCH_ANY));
        assertThat(replicaDeleteRequest.versionType(), equalTo(VersionType.INTERNAL));

        assertThat(primaryResponse.getItemId(), equalTo(0));
        assertThat(primaryResponse.getId(), equalTo("id"));
        assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.DELETE));
        assertFalse(primaryResponse.isFailed());

        assertThat(response.getResult(), equalTo(DocWriteResponse.Result.NOT_FOUND));
        assertThat(response.getShardId(), equalTo(shard.shardId()));
        assertThat(response.getIndex(), equalTo("index"));
        assertThat(response.getId(), equalTo("id"));
        assertThat(response.getVersion(), equalTo(1L));
        assertThat(response.getSeqNo(), equalTo(0L));
        assertThat(response.forcedRefresh(), equalTo(false));

        // Now do the same after indexing the document, it should now find and delete the document
        indexDoc(shard, "_doc", "id", "{}");

        writeRequest = new DeleteRequest("index", "id");
        items[0] = new BulkItemRequest(0, writeRequest);
        bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        location = context.getLocationToSync();

        randomlySetIgnoredPrimaryResponse(items[0]);

        context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        TransportShardBulkAction.executeBulkItemRequest(
            context,
            null,
            threadPool::absoluteTimeInMillis,
            new NoopMappingUpdatePerformer(),
            (listener, mappingVersion) -> {},
            ASSERTING_DONE_LISTENER,
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );
        assertFalse(context.hasMoreOperationsToExecute());

        // Translog changes, because the document was deleted
        assertThat(context.getLocationToSync(), not(location));

        replicaRequest = bulkShardRequest.items()[0];
        replicaDeleteRequest = replicaRequest.request();
        primaryResponse = replicaRequest.getPrimaryResponse();
        response = primaryResponse.getResponse();

        // Any version can be matched on replica
        assertThat(replicaDeleteRequest.version(), equalTo(Versions.MATCH_ANY));
        assertThat(replicaDeleteRequest.versionType(), equalTo(VersionType.INTERNAL));

        assertThat(primaryResponse.getItemId(), equalTo(0));
        assertThat(primaryResponse.getId(), equalTo("id"));
        assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.DELETE));
        assertFalse(primaryResponse.isFailed());

        assertThat(response.getResult(), equalTo(DocWriteResponse.Result.DELETED));
        assertThat(response.getShardId(), equalTo(shard.shardId()));
        assertThat(response.getIndex(), equalTo("index"));
        assertThat(response.getId(), equalTo("id"));
        assertThat(response.getVersion(), equalTo(3L));
        assertThat(response.getSeqNo(), equalTo(2L));
        assertThat(response.forcedRefresh(), equalTo(false));

        assertDocCount(shard, 0);
        closeShards(shard);
    }

    public void testNoopUpdateRequest() throws Exception {
        DocWriteRequest<UpdateRequest> writeRequest = new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value");
        BulkItemRequest primaryRequest = new BulkItemRequest(0, writeRequest);

        DocWriteResponse noopUpdateResponse = new UpdateResponse(shardId, "id", 0, 2, 1, DocWriteResponse.Result.NOOP);

        IndexShard shard = mockShard(null, null);
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.DEFAULT);
        when(shard.routingEntry()).thenReturn(shardRouting);

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                noopUpdateResponse,
                DocWriteResponse.Result.NOOP,
                Collections.singletonMap("field", "value"),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] { primaryRequest };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        randomlySetIgnoredPrimaryResponse(primaryRequest);

        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        TransportShardBulkAction.executeBulkItemRequest(
            context,
            updateHelper,
            threadPool::absoluteTimeInMillis,
            new NoopMappingUpdatePerformer(),
            (listener, mappingVersion) -> {},
            ASSERTING_DONE_LISTENER,
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );

        assertFalse(context.hasMoreOperationsToExecute());

        // Basically nothing changes in the request since it's a noop
        assertThat(context.getLocationToSync(), nullValue());
        BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();
        assertThat(primaryResponse.getItemId(), equalTo(0));
        assertThat(primaryResponse.getId(), equalTo("id"));
        assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.UPDATE));
        assertThat(primaryResponse.getResponse(), equalTo(noopUpdateResponse));
        assertThat(primaryResponse.getResponse().getResult(), equalTo(DocWriteResponse.Result.NOOP));
        assertThat(bulkShardRequest.items().length, equalTo(1));
        assertEquals(primaryRequest, bulkShardRequest.items()[0]); // check that bulk item was not mutated
        assertThat(primaryResponse.getResponse().getSeqNo(), equalTo(0L));
    }

    public void testUpdateRequestWithFailure() throws Exception {
        IndexSettings indexSettings = new IndexSettings(indexMetadata(), Settings.EMPTY);
        DocWriteRequest<UpdateRequest> writeRequest = new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value");
        BulkItemRequest primaryRequest = new BulkItemRequest(0, writeRequest);

        IndexRequest updateResponse = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "field", "value");

        Exception err = new ElasticsearchException("I'm dead <(x.x)>");
        Engine.IndexResult indexResult = new Engine.IndexResult(err, 0, 0, 0, "id");
        IndexShard shard = mockShard(indexSettings, null);
        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
            indexResult
        );
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.DEFAULT);
        when(shard.routingEntry()).thenReturn(shardRouting);

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                updateResponse,
                randomBoolean() ? DocWriteResponse.Result.CREATED : DocWriteResponse.Result.UPDATED,
                Collections.singletonMap("field", "value"),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] { primaryRequest };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        randomlySetIgnoredPrimaryResponse(primaryRequest);

        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        TransportShardBulkAction.executeBulkItemRequest(
            context,
            updateHelper,
            threadPool::absoluteTimeInMillis,
            new NoopMappingUpdatePerformer(),
            (listener, mappingVersion) -> {},
            ASSERTING_DONE_LISTENER,
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );
        assertFalse(context.hasMoreOperationsToExecute());

        // Since this was not a conflict failure, the primary response
        // should be filled out with the failure information
        assertNull(context.getLocationToSync());
        BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();
        assertThat(primaryResponse.getItemId(), equalTo(0));
        assertThat(primaryResponse.getId(), equalTo("id"));
        assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.UPDATE));
        assertTrue(primaryResponse.isFailed());
        assertThat(primaryResponse.getFailureMessage(), containsString("I'm dead <(x.x)>"));
        BulkItemResponse.Failure failure = primaryResponse.getFailure();
        assertThat(failure.getIndex(), equalTo("index"));
        assertThat(failure.getId(), equalTo("id"));
        assertThat(failure.getCause(), equalTo(err));
        assertThat(failure.getStatus(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
    }

    @SuppressWarnings("unchecked")
    public void testUpdateRequestWithConflictFailure() throws Exception {
        IndexSettings indexSettings = new IndexSettings(indexMetadata(), Settings.EMPTY);
        int retries = randomInt(4);
        DocWriteRequest<UpdateRequest> writeRequest = new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value")
            .retryOnConflict(retries);
        BulkItemRequest primaryRequest = new BulkItemRequest(0, writeRequest);

        // We want to account for update expansion
        String value = randomBoolean() ? "value" : "x".repeat(randomIntBetween(1024, 4096));
        IndexRequest updateResponse = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "field", value);
        DocumentParsingProvider documentParsingProvider = mock(DocumentParsingProvider.class);

        Exception err = new VersionConflictEngineException(shardId, "id", "I'm conflicted <(;_;)>");
        Engine.IndexResult indexResult = new Engine.IndexResult(err, 0, 0, 0, "id");
        IndexShard shard = mockShard(indexSettings, null);
        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
            indexResult
        );
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.DEFAULT);
        when(shard.routingEntry()).thenReturn(shardRouting);

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                updateResponse,
                randomBoolean() ? DocWriteResponse.Result.CREATED : DocWriteResponse.Result.UPDATED,
                Collections.singletonMap("field", value),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] { primaryRequest };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        randomlySetIgnoredPrimaryResponse(primaryRequest);

        IndexingPressure indexingPressure = new IndexingPressure(pressureSettings);

        final long indexingBytes = bulkShardRequest.ramBytesUsed();
        final long maxMemoryOverhead = TransportShardBulkAction.getMaxOperationMemoryOverhead(bulkShardRequest);

        try (Releasable coordinating = indexingPressure.markCoordinatingOperationStarted(1, indexingBytes, false);) {
            try (
                IndexingPressure.PrimaryExpansionTracker tracker = indexingPressure.trackPrimaryOperationExpansion(
                    1,
                    maxMemoryOverhead,
                    false
                );
            ) {
                BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard, tracker);

                for (int i = 0; i < retries + 1; i++) {
                    assertTrue(context.hasMoreOperationsToExecute());
                    TransportShardBulkAction.executeBulkItemRequest(
                        context,
                        updateHelper,
                        threadPool::absoluteTimeInMillis,
                        new NoopMappingUpdatePerformer(),
                        (listener, mappingVersion) -> listener.onResponse(null),
                        ASSERTING_DONE_LISTENER,
                        documentParsingProvider,
                        threadPool.executor(Names.WRITE)
                    );

                    // For the retries, the expansion change should be reverted
                    long expectedSize = indexingBytes + maxMemoryOverhead;
                    if (i == retries) {
                        expectedSize += BulkPrimaryExecutionContext.expansionDeltaBytes(writeRequest, updateResponse);
                    }
                    assertEquals(expectedSize, indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes());
                }
                assertFalse(context.hasMoreOperationsToExecute());

                assertNull(context.getLocationToSync());
                BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();
                assertThat(primaryResponse.getItemId(), equalTo(0));
                assertThat(primaryResponse.getId(), equalTo("id"));
                assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.UPDATE));
                assertTrue(primaryResponse.isFailed());
                assertThat(primaryResponse.getFailureMessage(), containsString("I'm conflicted <(;_;)>"));
                BulkItemResponse.Failure failure = primaryResponse.getFailure();
                assertThat(failure.getIndex(), equalTo("index"));
                assertThat(failure.getId(), equalTo("id"));
                assertThat(failure.getCause(), equalTo(err));
                assertThat(failure.getStatus(), equalTo(RestStatus.CONFLICT));

                verify(documentParsingProvider, times(retries + 1)).newMeteringParserDecorator();
            }
        }
    }

    @SuppressWarnings("unchecked")
    public void testUpdateRequestWithSuccess() throws Exception {
        IndexSettings indexSettings = new IndexSettings(indexMetadata(), Settings.EMPTY);
        DocWriteRequest<UpdateRequest> writeRequest = new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value");
        BulkItemRequest primaryRequest = new BulkItemRequest(0, writeRequest);

        String value = randomBoolean() ? "value" : "x".repeat(randomIntBetween(1024, 4096));
        IndexRequest updateResponse = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "field", value);
        DocumentParsingProvider documentParsingProvider = mock(DocumentParsingProvider.class);

        boolean created = randomBoolean();
        Translog.Location resultLocation = new Translog.Location(42, 42, 42);
        Engine.IndexResult indexResult = new FakeIndexResult(1, 1, 13, created, resultLocation, "id");
        IndexShard shard = mockShard(indexSettings, null);
        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
            indexResult
        );
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.DEFAULT);
        when(shard.routingEntry()).thenReturn(shardRouting);

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                updateResponse,
                created ? DocWriteResponse.Result.CREATED : DocWriteResponse.Result.UPDATED,
                Collections.singletonMap("field", value),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] { primaryRequest };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        randomlySetIgnoredPrimaryResponse(primaryRequest);

        IndexingPressure indexingPressure = new IndexingPressure(pressureSettings);

        final long indexingBytes = bulkShardRequest.ramBytesUsed();
        final long maxMemoryOverhead = TransportShardBulkAction.getMaxOperationMemoryOverhead(bulkShardRequest);

        try (Releasable coordinating = indexingPressure.markCoordinatingOperationStarted(1, indexingBytes, false);) {
            try (
                IndexingPressure.PrimaryExpansionTracker tracker = indexingPressure.trackPrimaryOperationExpansion(
                    1,
                    maxMemoryOverhead,
                    false
                );
            ) {
                BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard, tracker);
                assertEquals(indexingBytes + maxMemoryOverhead, indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes());
                TransportShardBulkAction.executeBulkItemRequest(
                    context,
                    updateHelper,
                    threadPool::absoluteTimeInMillis,
                    new NoopMappingUpdatePerformer(),
                    (listener, mappingVersion) -> {},
                    ASSERTING_DONE_LISTENER,
                    documentParsingProvider,
                    threadPool.executor(Names.WRITE)
                );
                assertFalse(context.hasMoreOperationsToExecute());

                // Check that the translog is successfully advanced
                assertThat(context.getLocationToSync(), equalTo(resultLocation));
                assertThat(bulkShardRequest.items()[0].request(), equalTo(updateResponse));
                // Since this was not a conflict failure, the primary response
                // should be filled out with the failure information
                BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();
                assertThat(primaryResponse.getItemId(), equalTo(0));
                assertThat(primaryResponse.getId(), equalTo("id"));
                assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.UPDATE));
                DocWriteResponse response = primaryResponse.getResponse();
                assertThat(response.status(), equalTo(created ? RestStatus.CREATED : RestStatus.OK));
                assertThat(response.getSeqNo(), equalTo(13L));

                // If there is expansion the size should change
                long expectedChange = BulkPrimaryExecutionContext.expansionDeltaBytes(writeRequest, updateResponse);
                long expectedSize = indexingBytes + maxMemoryOverhead + expectedChange;
                assertEquals(expectedSize, indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes());

                verify(documentParsingProvider).newMeteringParserDecorator();
            }
        }
    }

    private ShardRouting newShardRouting(ShardRouting.Role role) {
        final UnassignedInfo unassignedInfo = new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "_message");
        return ShardRouting.newUnassigned(
            shardId,
            true,
            RecoverySource.ExistingStoreRecoverySource.INSTANCE,
            unassignedInfo,
            role,
            RecoveryPriority.UNASSIGNED_NEW_PRIMARY
        );
    }

    public void testRequestItemAreNotReplacedByPreparedRequestWhenRunningInServerless() throws Exception {
        IndexSettings indexSettings = new IndexSettings(indexMetadata(), Settings.EMPTY);
        DocWriteRequest<UpdateRequest> writeRequest = new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value");
        BulkItemRequest primaryRequest = new BulkItemRequest(0, writeRequest);

        String value = randomBoolean() ? "value" : "x".repeat(randomIntBetween(1024, 4096));
        IndexRequest updateResponse = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "field", value);
        DocumentParsingProvider documentParsingProvider = mock(DocumentParsingProvider.class);

        Translog.Location resultLocation = new Translog.Location(42, 42, 42);
        Engine.IndexResult indexResult = new FakeIndexResult(1, 1, 13, false, resultLocation, "id");
        IndexShard shard = mockShard(indexSettings, null);
        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
            indexResult
        );
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.INDEX_ONLY);
        when(shard.routingEntry()).thenReturn(shardRouting);

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                updateResponse,
                DocWriteResponse.Result.UPDATED,
                Collections.singletonMap("field", value),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] { primaryRequest };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        IndexingPressure indexingPressure = new IndexingPressure(pressureSettings);

        final long indexingBytes = bulkShardRequest.ramBytesUsed();
        final long maxMemoryOverhead = TransportShardBulkAction.getMaxOperationMemoryOverhead(bulkShardRequest);

        try (Releasable coordinating = indexingPressure.markCoordinatingOperationStarted(1, indexingBytes, false);) {
            try (
                IndexingPressure.PrimaryExpansionTracker tracker = indexingPressure.trackPrimaryOperationExpansion(
                    1,
                    maxMemoryOverhead,
                    false
                );
            ) {
                BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard, tracker);
                TransportShardBulkAction.executeBulkItemRequest(
                    context,
                    updateHelper,
                    threadPool::absoluteTimeInMillis,
                    new NoopMappingUpdatePerformer(),
                    (listener, mappingVersion) -> {},
                    ASSERTING_DONE_LISTENER,
                    documentParsingProvider,
                    threadPool.executor(Names.WRITE)
                );
                assertFalse(context.hasMoreOperationsToExecute());

                // If there was an expansion the chang in size should have been reverted when the prepared update was dropped.
                assertEquals(indexingBytes + maxMemoryOverhead, indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes());

                // Check that the translog is successfully advanced
                assertThat(context.getLocationToSync(), equalTo(resultLocation));
                assertThat(bulkShardRequest.items()[0].request(), equalTo(writeRequest));

                verify(documentParsingProvider).newMeteringParserDecorator();
            }
        }
    }

    public void testUpdateRequestWithExpansionOverPrimaryLimit() throws Exception {
        IndexSettings indexSettings = new IndexSettings(indexMetadata(), Settings.EMPTY);
        DocWriteRequest<UpdateRequest> writeRequest = new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value");
        BulkItemRequest primaryRequest = new BulkItemRequest(0, writeRequest);

        String value = "x".repeat(4096);
        IndexRequest updateResponse = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "field", value);
        DocumentParsingProvider documentParsingProvider = mock(DocumentParsingProvider.class);

        boolean created = randomBoolean();
        Translog.Location resultLocation = new Translog.Location(42, 42, 42);
        Engine.IndexResult indexResult = new FakeIndexResult(1, 1, 13, created, resultLocation, "id");
        IndexShard shard = mockShard(indexSettings, null);
        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
            indexResult
        );
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.DEFAULT);
        when(shard.routingEntry()).thenReturn(shardRouting);

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                updateResponse,
                created ? DocWriteResponse.Result.CREATED : DocWriteResponse.Result.UPDATED,
                Collections.singletonMap("field", value),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] { primaryRequest };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        randomlySetIgnoredPrimaryResponse(primaryRequest);

        final long indexingBytes = bulkShardRequest.ramBytesUsed();
        final long maxMemoryOverhead = TransportShardBulkAction.getMaxOperationMemoryOverhead(bulkShardRequest);
        final long maxPrimaryBytes = maxMemoryOverhead + indexingBytes + 1024;

        Settings pressureSettings = Settings.builder()
            .put(IndexingPressure.MAX_COORDINATING_BYTES.getKey(), "10KB")
            .put(IndexingPressure.MAX_PRIMARY_BYTES.getKey(), maxPrimaryBytes + "B")
            .put(IndexingPressure.MAX_REPLICA_BYTES.getKey(), "15KB")
            .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK.getKey(), "8KB")
            .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK_SIZE.getKey(), "1KB")
            .put(IndexingPressure.SPLIT_BULK_HIGH_WATERMARK.getKey(), "9KB")
            .put(IndexingPressure.SPLIT_BULK_HIGH_WATERMARK_SIZE.getKey(), "128B")
            .put(IndexingPressure.MAX_OPERATION_SIZE.getKey(), "128B")
            .build();

        IndexingPressure indexingPressure = new IndexingPressure(pressureSettings);

        try (Releasable coordinating = indexingPressure.markCoordinatingOperationStarted(1, indexingBytes, false);) {
            try (
                IndexingPressure.PrimaryExpansionTracker tracker = indexingPressure.trackPrimaryOperationExpansion(
                    1,
                    maxMemoryOverhead,
                    false
                );
            ) {
                BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard, tracker);
                assertEquals(indexingBytes + maxMemoryOverhead, indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes());

                TransportShardBulkAction.executeBulkItemRequest(
                    context,
                    updateHelper,
                    threadPool::absoluteTimeInMillis,
                    new NoopMappingUpdatePerformer(),
                    (listener, mappingVersion) -> {},
                    ASSERTING_DONE_LISTENER,
                    documentParsingProvider,
                    threadPool.executor(Names.WRITE)
                );

                assertFalse(context.hasMoreOperationsToExecute());
                verify(shard, never()).applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean());
                assertEquals(indexingBytes + maxMemoryOverhead, indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes());
                assertEquals(1L, indexingPressure.stats().getPrimaryRejections());

                BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();
                assertThat(primaryResponse.getItemId(), equalTo(0));
                assertThat(primaryResponse.getId(), equalTo("id"));
                assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.UPDATE));
                assertTrue(primaryResponse.isFailed());
                assertEquals(RestStatus.TOO_MANY_REQUESTS, primaryResponse.status());
                assertThat(primaryResponse.getFailure().getCause(), instanceOf(EsRejectedExecutionException.class));
            }
        }
    }

    public void testRejectedUpdateExpansionDoesNotOverReleaseWhenRunningInServerless() throws Exception {
        IndexSettings indexSettings = new IndexSettings(indexMetadata(), Settings.EMPTY);
        DocWriteRequest<UpdateRequest> writeRequest = new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value");
        BulkItemRequest primaryRequest = new BulkItemRequest(0, writeRequest);

        String value = randomAlphanumericOfLength(4096);
        IndexRequest updateResponse = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "field", value);
        DocumentParsingProvider documentParsingProvider = mock(DocumentParsingProvider.class);

        IndexShard shard = mockShard(indexSettings, null);
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.INDEX_ONLY);
        when(shard.routingEntry()).thenReturn(shardRouting);

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                updateResponse,
                DocWriteResponse.Result.UPDATED,
                Collections.singletonMap("field", randomAlphanumericOfLength(value.length())),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] { primaryRequest };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        randomlySetIgnoredPrimaryResponse(primaryRequest);

        final long indexingBytes = bulkShardRequest.ramBytesUsed();
        final long maxMemoryOverhead = TransportShardBulkAction.getMaxOperationMemoryOverhead(bulkShardRequest);
        final long maxPrimaryBytes = maxMemoryOverhead + indexingBytes + 1024;

        Settings pressureSettings = Settings.builder()
            .put(IndexingPressure.MAX_PRIMARY_BYTES.getKey(), maxPrimaryBytes + "B")
            .put(IndexingPressure.MAX_OPERATION_SIZE.getKey(), "128B")
            .build();

        IndexingPressure indexingPressure = new IndexingPressure(pressureSettings);

        try (Releasable coordinating = indexingPressure.markCoordinatingOperationStarted(1, indexingBytes, false)) {
            try (
                IndexingPressure.PrimaryExpansionTracker tracker = indexingPressure.trackPrimaryOperationExpansion(
                    1,
                    maxMemoryOverhead,
                    false
                )
            ) {
                BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard, tracker);
                assertEquals(indexingBytes + maxMemoryOverhead, indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes());
                assertEquals(maxMemoryOverhead, indexingPressure.stats().getCurrentPrimaryBytes());

                TransportShardBulkAction.executeBulkItemRequest(
                    context,
                    updateHelper,
                    threadPool::absoluteTimeInMillis,
                    new NoopMappingUpdatePerformer(),
                    (listener, mappingVersion) -> {},
                    ASSERTING_DONE_LISTENER,
                    documentParsingProvider,
                    threadPool.executor(Names.WRITE)
                );

                assertFalse(context.hasMoreOperationsToExecute());
                assertTrue(bulkShardRequest.items()[0].getPrimaryResponse().isFailed());
                assertEquals(1L, indexingPressure.stats().getPrimaryRejections());

                assertEquals(indexingBytes + maxMemoryOverhead, indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes());
                assertEquals(maxMemoryOverhead, indexingPressure.stats().getCurrentPrimaryBytes());
            }
        }
        assertEquals(0L, indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes());
        assertEquals(0L, indexingPressure.stats().getCurrentPrimaryBytes());
    }

    public void testUpdateWithDelete() throws Exception {
        IndexSettings indexSettings = new IndexSettings(indexMetadata(), Settings.EMPTY);
        DocWriteRequest<UpdateRequest> writeRequest = new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value");
        BulkItemRequest primaryRequest = new BulkItemRequest(0, writeRequest);

        DeleteRequest updateResponse = new DeleteRequest("index", "id");

        boolean found = randomBoolean();
        Translog.Location resultLocation = new Translog.Location(42, 42, 42);
        final long resultSeqNo = 13;
        Engine.DeleteResult deleteResult = new FakeDeleteResult(1, 1, resultSeqNo, found, resultLocation, "id");
        IndexShard shard = mockShard(indexSettings, null);
        // applyDeleteOperationOnPrimary now takes the routing (threaded through for slice-enabled indices), so the stub
        // must match the 6-arg overload (version, id, routing, versionType, ifSeqNo, ifPrimaryTerm).
        when(shard.applyDeleteOperationOnPrimary(anyLong(), any(), any(), any(), anyLong(), anyLong())).thenReturn(deleteResult);
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.DEFAULT);
        when(shard.routingEntry()).thenReturn(shardRouting);

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                updateResponse,
                DocWriteResponse.Result.DELETED,
                Collections.singletonMap("field", "value"),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] { primaryRequest };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        randomlySetIgnoredPrimaryResponse(primaryRequest);

        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        TransportShardBulkAction.executeBulkItemRequest(
            context,
            updateHelper,
            threadPool::absoluteTimeInMillis,
            new NoopMappingUpdatePerformer(),
            (listener, mappingVersion) -> listener.onResponse(null),
            ASSERTING_DONE_LISTENER,
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );
        assertFalse(context.hasMoreOperationsToExecute());

        // Check that the translog is successfully advanced
        assertThat(context.getLocationToSync(), equalTo(resultLocation));
        assertThat(bulkShardRequest.items()[0].request(), equalTo(updateResponse));
        BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();
        assertThat(primaryResponse.getItemId(), equalTo(0));
        assertThat(primaryResponse.getId(), equalTo("id"));
        assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.UPDATE));
        DocWriteResponse response = primaryResponse.getResponse();
        assertThat(response.status(), equalTo(RestStatus.OK));
        assertThat(response.getSeqNo(), equalTo(resultSeqNo));
    }

    public void testFailureDuringUpdateProcessing() throws Exception {
        DocWriteRequest<UpdateRequest> writeRequest = new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value");
        BulkItemRequest primaryRequest = new BulkItemRequest(0, writeRequest);

        IndexShard shard = mockShard(null, null);
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.DEFAULT);
        when(shard.routingEntry()).thenReturn(shardRouting);

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        final ElasticsearchException err = new ElasticsearchException("oops");
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenThrow(err);
        BulkItemRequest[] items = new BulkItemRequest[] { primaryRequest };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        randomlySetIgnoredPrimaryResponse(primaryRequest);

        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        TransportShardBulkAction.executeBulkItemRequest(
            context,
            updateHelper,
            threadPool::absoluteTimeInMillis,
            new NoopMappingUpdatePerformer(),
            (listener, mappingVersion) -> {},
            ASSERTING_DONE_LISTENER,
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );
        assertFalse(context.hasMoreOperationsToExecute());

        assertNull(context.getLocationToSync());
        BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();
        assertThat(primaryResponse.getItemId(), equalTo(0));
        assertThat(primaryResponse.getId(), equalTo("id"));
        assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.UPDATE));
        assertTrue(primaryResponse.isFailed());
        assertThat(primaryResponse.getFailureMessage(), containsString("oops"));
        BulkItemResponse.Failure failure = primaryResponse.getFailure();
        assertThat(failure.getIndex(), equalTo("index"));
        assertThat(failure.getId(), equalTo("id"));
        assertThat(failure.getCause(), equalTo(err));
        assertThat(failure.getStatus(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
    }

    public void testTranslogPositionToSync() throws Exception {
        IndexShard shard = newStartedShard(true);

        try (var operationPermit = getOperationPermit(shard)) {
            BulkItemRequest[] items = new BulkItemRequest[randomIntBetween(2, 5)];
            for (int i = 0; i < items.length; i++) {
                DocWriteRequest<IndexRequest> writeRequest = new IndexRequest("index").id("id_" + i)
                    .source(Requests.INDEX_CONTENT_TYPE)
                    .opType(DocWriteRequest.OpType.INDEX);
                items[i] = new BulkItemRequest(i, writeRequest);
            }
            BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

            BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
            while (context.hasMoreOperationsToExecute()) {
                TransportShardBulkAction.executeBulkItemRequest(
                    context,
                    null,
                    threadPool::absoluteTimeInMillis,
                    new NoopMappingUpdatePerformer(),
                    (listener, mappingVersion) -> {},
                    ASSERTING_DONE_LISTENER,
                    DocumentParsingProvider.EMPTY_INSTANCE,
                    threadPool.executor(Names.WRITE)
                );
            }

            assertTrue(shard.isSyncNeeded());

            // if we sync the location, nothing else is unsynced
            CountDownLatch latch = new CountDownLatch(1);
            shard.syncAfterWrite(context.getLocationToSync(), e -> {
                if (e != null) {
                    throw new AssertionError(e);
                }
                latch.countDown();
            });

            latch.await();
            assertFalse(shard.isSyncNeeded());
        }

        closeShards(shard);
    }

    public void testNoOpReplicationOnPrimaryDocumentFailure() throws Exception {
        final IndexShard shard = spy(newStartedShard(false));
        BulkItemRequest itemRequest = new BulkItemRequest(0, new IndexRequest("index").source(Requests.INDEX_CONTENT_TYPE));
        final String failureMessage = "simulated primary failure";
        final IOException exception = new IOException(failureMessage);
        itemRequest.setPrimaryResponse(
            BulkItemResponse.failure(
                0,
                randomFrom(DocWriteRequest.OpType.CREATE, DocWriteRequest.OpType.DELETE, DocWriteRequest.OpType.INDEX),
                new BulkItemResponse.Failure("index", "1", exception, 1L, 1L)
            )
        );
        BulkItemRequest[] itemRequests = new BulkItemRequest[1];
        itemRequests[0] = itemRequest;
        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            itemRequests
        );
        TransportShardBulkAction.performOnReplica(bulkShardRequest, shard);
        verify(shard, times(1)).markSeqNoAsNoop(1, 1, exception.toString());
        closeShards(shard);
    }

    public void testBatchRowSourcesAreParsedInPlace() throws Exception {
        final String mapping = """
            {
              "properties": {
                "title": { "type": "keyword" },
                "count": { "type": "long" },
                "meta": { "properties": { "tag": { "type": "keyword" } } }
              }
            }""";
        IndexShard primary = newShard(shardId, true, "n1", indexMetadata(mapping), null);
        recoverShardFromStore(primary);
        IndexShard replica = newShard(shardId, false, "n2", indexMetadata(mapping), null);
        recoveryEmptyReplica(replica, true);

        // build initial documents
        int numDocs = 10;
        Map<String, Map<String, Object>> expectedById = new HashMap<>();
        List<BytesReference> sources = new ArrayList<>(numDocs);
        for (int i = 0; i < numDocs; i++) {
            try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON.xContent())) {
                builder.startObject().field("title", "doc-" + i).field("count", i);
                if (randomBoolean()) {
                    // heterogeneous rows: the nested object is absent from some of the documents
                    builder.startObject("meta").field("tag", "tag-" + i).endObject();
                }
                builder.endObject();
                BytesReference source = BytesReference.bytes(builder);
                sources.add(source);
                expectedById.put("id_" + i, XContentHelper.convertToMap(source, false, XContentType.JSON).v2());
            }
        }

        try (EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON)) {
            BulkItemRequest[] items = new BulkItemRequest[numDocs];
            for (int i = 0; i < numDocs; i++) {
                IndexRequest indexRequest = new IndexRequest("index").id("id_" + i);
                // the shape BulkShardRequest(StreamInput) produces on the receiving node: a row reference and no bytes
                indexRequest.indexSource().setSourceRow(batch, i, XContentType.JSON);
                items[i] = new BulkItemRequest(i, indexRequest);
            }
            BulkShardRequest request = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);
            request.setBulkShardBatch(new BulkShardBatch(batch));

            // Test the sequential path
            BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(request, primary);
            while (context.hasMoreOperationsToExecute()) {
                TransportShardBulkAction.executeBulkItemRequest(
                    context,
                    null,
                    threadPool::absoluteTimeInMillis,
                    new NoopMappingUpdatePerformer(),
                    (listener, mappingVersion) -> {},
                    ASSERTING_DONE_LISTENER,
                    DocumentParsingProvider.EMPTY_INSTANCE,
                    threadPool.executor(Names.WRITE)
                );
            }
            // Assert that documents were indexed
            assertNotNull(context.getLocationToSync());

            for (int i = 0; i < numDocs; i++) {
                BulkItemResponse response = items[i].getPrimaryResponse();
                assertFalse(response.toString(), response.isFailed());
                assertThat(response.getId(), equalTo("id_" + i));
                IndexRequest indexRequest = (IndexRequest) items[i].request();
                assertTrue("the sequential path must not inline the row", indexRequest.indexSource().hasSourceRow());
                assertThat(indexRequest.source().length(), equalTo(0));
            }
            assertStoredSources(primary, expectedById);

            // Perform the same on the replica
            TransportShardBulkAction.performOnReplica(request, replica);
            assertStoredSources(replica, expectedById);
        }
        closeShards(primary, replica);
    }

    private void assertStoredSources(IndexShard shard, Map<String, Map<String, Object>> expectedById) throws IOException {
        Map<String, Map<String, Object>> storedById = new HashMap<>();
        for (DocIdSeqNoAndSource doc : getDocIdAndSeqNos(shard)) {
            storedById.put(doc.id(), XContentHelper.convertToMap(new BytesArray(doc.source()), false, XContentType.JSON).v2());
        }
        assertThat(storedById, equalTo(expectedById));
    }

    public void testRetries() throws Exception {
        IndexSettings indexSettings = new IndexSettings(indexMetadata(), Settings.EMPTY);
        UpdateRequest writeRequest = new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value");
        // the beating will continue until success has come.
        writeRequest.retryOnConflict(Integer.MAX_VALUE);
        BulkItemRequest primaryRequest = new BulkItemRequest(0, writeRequest);

        IndexRequest updateResponse = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "field", "value");

        Exception err = new VersionConflictEngineException(shardId, "id", "I'm conflicted <(;_;)>");
        Engine.IndexResult conflictedResult = new Engine.IndexResult(err, 0, "id");
        Engine.IndexResult mappingUpdate = new Engine.IndexResult(DynamicMappingUpdate.INITIAL, "id");
        Translog.Location resultLocation = new Translog.Location(42, 42, 42);
        Engine.IndexResult success = new FakeIndexResult(1, 1, 13, true, resultLocation, "id");

        MapperService mapperService = mock(MapperService.class);
        DocumentMapper mergedDocMapper = mock(DocumentMapper.class);
        when(mergedDocMapper.mappingSource()).thenReturn(CompressedXContent.fromJSON("{}"));
        when(mapperService.merge(any(), any(CompressedXContent.class), any())).thenReturn(mergedDocMapper);

        IndexShard shard = mockShard(indexSettings, mapperService);
        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenAnswer(ir -> {
            if (randomBoolean()) {
                return conflictedResult;
            }
            if (randomBoolean()) {
                return mappingUpdate;
            } else {
                return success;
            }
        });
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.DEFAULT);
        when(shard.routingEntry()).thenReturn(shardRouting);

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                updateResponse,
                randomBoolean() ? DocWriteResponse.Result.CREATED : DocWriteResponse.Result.UPDATED,
                Collections.singletonMap("field", "value"),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] { primaryRequest };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        final CountDownLatch latch = new CountDownLatch(1);
        TransportShardBulkAction.performOnPrimary(
            bulkShardRequest,
            shard,
            updateHelper,
            threadPool::absoluteTimeInMillis,
            new NoopMappingUpdatePerformer(),
            (listener, mappingVersion) -> listener.onResponse(null),
            new LatchedActionListener<>(ActionTestUtils.assertNoFailureListener(result -> {
                assertThat(((WritePrimaryResult<BulkShardRequest, BulkShardResponse>) result).location, equalTo(resultLocation));
                BulkItemResponse primaryResponse = result.replicaRequest().items()[0].getPrimaryResponse();
                assertThat(primaryResponse.getItemId(), equalTo(0));
                assertThat(primaryResponse.getId(), equalTo("id"));
                assertThat(primaryResponse.getOpType(), equalTo(DocWriteRequest.OpType.UPDATE));
                DocWriteResponse response = primaryResponse.getResponse();
                assertThat(response.status(), equalTo(RestStatus.CREATED));
                assertThat(response.getSeqNo(), equalTo(13L));
            }), latch),
            threadPool.executor(Names.WRITE)
        );
        latch.await();
    }

    /**
     * Mapping updates are only sent together on the indices that enable it, every operation sends its own update otherwise.
     */
    public void testMappingUpdatesAreNotSentTogetherByDefault() throws Exception {
        IndexShard shard = newStartedShard(true);
        int numDocs = between(3, 30);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, new IndexRequest("index").id("id_" + i).source(Requests.INDEX_CONTENT_TYPE, "field_" + i, i));
        }

        List<CompressedXContent> updates = performOnPrimaryApplyingMappingUpdates(shard, items);

        assertThat(updates.size(), equalTo(numDocs));
        for (int i = 0; i < numDocs; i++) {
            assertFalse(items[i].getPrimaryResponse().isFailed());
        }
        assertDocCount(shard, numDocs);
        closeShards(shard);
    }

    /**
     * The first operation that needs a mapping update sends its own. The second one that needs an update also sends the updates
     * of the operations that follow it, so that a request where every document adds a field only updates the mappings twice.
     */
    public void testMappingUpdatesOfFollowingOperationsAreSentTogether() throws Exception {
        IndexShard shard = newStartedShard(
            true,
            Settings.builder().put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true).build()
        );
        int numDocs = between(3, 30);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, new IndexRequest("index").id("id_" + i).source(Requests.INDEX_CONTENT_TYPE, "field_" + i, i));
        }

        List<CompressedXContent> updates = performOnPrimaryApplyingMappingUpdates(shard, items);

        assertThat(updates.size(), equalTo(2));
        for (int i = 0; i < numDocs; i++) {
            assertFalse(items[i].getPrimaryResponse().isFailed());
            assertThat(shard.mapperService().fieldType("field_" + i), notNullValue());
        }
        assertDocCount(shard, numDocs);
        closeShards(shard);
    }

    /**
     * The look-ahead stops at a document that maps a field differently than a previous document of the request. That document fails
     * when its turn comes, as it would without the look-ahead, and none of its fields are mapped.
     */
    public void testMappingUpdateLookAheadStopsAtConflictingOperation() throws Exception {
        IndexShard shard = newStartedShard(
            true,
            Settings.builder().put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true).build()
        );
        BulkItemRequest[] items = new BulkItemRequest[] {
            new BulkItemRequest(0, new IndexRequest("index").id("id_0").source(Requests.INDEX_CONTENT_TYPE, "field_0", 0)),
            new BulkItemRequest(1, new IndexRequest("index").id("id_1").source(Requests.INDEX_CONTENT_TYPE, "field_1", 1)),
            new BulkItemRequest(2, new IndexRequest("index").id("id_2").source(Requests.INDEX_CONTENT_TYPE, "field_2", 2)),
            new BulkItemRequest(
                3,
                new IndexRequest("index").id("id_3").source(Requests.INDEX_CONTENT_TYPE, "field_1", "not a number", "field_3", 3)
            ),
            new BulkItemRequest(4, new IndexRequest("index").id("id_4").source(Requests.INDEX_CONTENT_TYPE, "field_4", 4)) };

        List<CompressedXContent> updates = performOnPrimaryApplyingMappingUpdates(shard, items);

        // field_0, then field_1 and field_2 together, then field_4
        assertThat(updates.size(), equalTo(3));
        for (int i = 0; i < items.length; i++) {
            assertThat(items[i].getPrimaryResponse().isFailed(), equalTo(i == 3));
        }
        assertThat(shard.mapperService().fieldType("field_1").typeName(), equalTo("long"));
        assertThat(shard.mapperService().fieldType("field_3"), nullValue());
        assertThat(shard.mapperService().fieldType("field_4"), notNullValue());
        assertDocCount(shard, items.length - 1);
        closeShards(shard);
    }

    /**
     * The look-ahead for dynamic mapping updates stops at a document that the primary rejects because its content type cannot be
     * detected, so that the fields of the rejected document are not mapped.
     */
    public void testMappingUpdateLookAheadStopsAtUndetectableSource() throws Exception {
        IndexShard shard = newStartedShard(
            true,
            Settings.builder().put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true).build()
        );
        BulkItemRequest[] items = new BulkItemRequest[] {
            new BulkItemRequest(0, new IndexRequest("index").id("id_0").source(Requests.INDEX_CONTENT_TYPE, "field_0", 0)),
            new BulkItemRequest(1, new IndexRequest("index").id("id_1").source(Requests.INDEX_CONTENT_TYPE, "field_1", 1)),
            new BulkItemRequest(2, new IndexRequest("index").id("id_2").source(Requests.INDEX_CONTENT_TYPE, "field_2", 2)),
            new BulkItemRequest(3, new IndexRequest("index").id("id_3").source("field_3: 3\n", XContentType.YAML)),
            new BulkItemRequest(4, new IndexRequest("index").id("id_4").source(Requests.INDEX_CONTENT_TYPE, "field_4", 4)) };

        List<CompressedXContent> updates = performOnPrimaryApplyingMappingUpdates(shard, items);

        // field_0, then field_1 and field_2 together, then field_4
        assertThat(updates.size(), equalTo(3));
        for (int i = 0; i < items.length; i++) {
            assertThat(items[i].getPrimaryResponse().isFailed(), equalTo(i == 3));
        }
        assertThat(items[3].getPrimaryResponse().getFailure().getCause(), instanceOf(DocumentParsingException.class));
        assertThat(shard.mapperService().fieldType("field_2"), notNullValue());
        assertThat(shard.mapperService().fieldType("field_3"), nullValue());
        assertThat(shard.mapperService().fieldType("field_4"), notNullValue());
        assertDocCount(shard, items.length - 1);
        closeShards(shard);
    }

    /**
     * The updates of the request add more dimension fields than the index allows. The limit only applies to the mappings as a
     * whole, so the combined update is given up and every operation sends its own update: the first documents are indexed and
     * the ones that go over the limit fail, as they do without the look-ahead.
     */
    public void testMappingUpdateLookAheadIsGivenUpWhenCombinedUpdateIsRejected() throws Exception {
        int limit = between(2, 5);
        IndexShard shard = newStartedShard(
            true,
            Settings.builder()
                .put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true)
                .put(MapperService.INDEX_MAPPING_DIMENSION_FIELDS_LIMIT_SETTING.getKey(), limit)
                .build()
        );
        shard.mapperService().merge(MapperService.SINGLE_MAPPING_NAME, new CompressedXContent("""
            {
              "_doc": {
                "dynamic_templates": [
                  { "dimensions": { "match": "dimension_*", "mapping": { "type": "keyword", "time_series_dimension": true } } }
                ]
              }
            }"""), MapperService.MergeReason.MAPPING_UPDATE);
        int numDocs = limit + between(2, 5);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(
                i,
                new IndexRequest("index").id("id_" + i).source(Requests.INDEX_CONTENT_TYPE, "dimension_" + i, "value")
            );
        }

        List<CompressedXContent> updates = performOnPrimaryApplyingMappingUpdates(shard, items);

        assertThat(updates.size(), equalTo(numDocs));
        for (int i = 0; i < numDocs; i++) {
            assertThat(items[i].getPrimaryResponse().isFailed(), equalTo(i >= limit));
            assertThat(shard.mapperService().fieldType("dimension_" + i), i < limit ? notNullValue() : nullValue());
        }
        assertDocCount(shard, limit);
        closeShards(shard);
    }

    /**
     * The request adds more fields than the total fields limit allows and the index ignores dynamic fields beyond the limit. The
     * fields are mapped in the order of the documents until the limit is reached, and the remaining ones are ignored.
     */
    public void testMappingUpdateLookAheadRespectsTotalFieldsLimit() throws Exception {
        int limit = between(3, 10);
        IndexShard shard = newStartedShard(
            true,
            Settings.builder()
                .put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true)
                .put(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), limit)
                .put(MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey(), true)
                .build()
        );
        int numDocs = limit + between(1, 10);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, new IndexRequest("index").id("id_" + i).source(Requests.INDEX_CONTENT_TYPE, "field_" + i, i));
        }

        performOnPrimaryApplyingMappingUpdates(shard, items);

        for (int i = 0; i < numDocs; i++) {
            assertFalse(items[i].getPrimaryResponse().isFailed());
            assertThat(shard.mapperService().fieldType("field_" + i), i < limit ? notNullValue() : nullValue());
        }
        assertDocCount(shard, numDocs);
        closeShards(shard);
    }

    /**
     * The index has a runtime field, which hides the values of the same path from dynamic mapping. A document that maps an object
     * at that path makes the documents that have a value there fail, so its update is not combined with the following ones.
     */
    public void testMappingUpdateLookAheadWithObjectMappedOverRuntimeField() throws Exception {
        IndexShard shard = newStartedShard(
            true,
            Settings.builder().put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true).build()
        );
        shard.mapperService().merge(MapperService.SINGLE_MAPPING_NAME, new CompressedXContent("""
            { "_doc": { "runtime": { "hidden": { "type": "long" } } } }"""), MapperService.MergeReason.MAPPING_UPDATE);
        BulkItemRequest[] items = new BulkItemRequest[] {
            new BulkItemRequest(0, new IndexRequest("index").id("id_0").source(Requests.INDEX_CONTENT_TYPE, "field_0", 0)),
            new BulkItemRequest(1, new IndexRequest("index").id("id_1").source(Requests.INDEX_CONTENT_TYPE, "hidden", Map.of("sub", 1))),
            new BulkItemRequest(2, new IndexRequest("index").id("id_2").source(Requests.INDEX_CONTENT_TYPE, "hidden", 2, "field_2", 2)),
            new BulkItemRequest(3, new IndexRequest("index").id("id_3").source(Requests.INDEX_CONTENT_TYPE, "field_3", 3)) };

        List<CompressedXContent> updates = performOnPrimaryApplyingMappingUpdates(shard, items);

        // field_0, then the object, then field_3
        assertThat(updates.size(), equalTo(3));
        for (int i = 0; i < items.length; i++) {
            assertThat(items[i].getPrimaryResponse().isFailed(), equalTo(i == 2));
        }
        assertThat(shard.mapperService().fieldType("field_2"), nullValue());
        assertThat(shard.mapperService().fieldType("field_3"), notNullValue());
        assertDocCount(shard, items.length - 1);
        closeShards(shard);
    }

    /**
     * The mappings reject the update of several operations, so the operation sends its own update. It only fails if that update
     * fails too. The following operations send their own update when their turn comes.
     */
    public void testFailureToUpdateMappingsWithCombinedUpdate() throws Exception {
        IndexShard shard = newStartedShard(
            true,
            Settings.builder().put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true).build()
        );
        int numDocs = between(3, 20);
        boolean ownUpdateFails = randomBoolean();
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, new IndexRequest("index").id("id_" + i).source(Requests.INDEX_CONTENT_TYPE, "field_" + i, i));
        }
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);
        List<CompressedXContent> updates = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);
        TransportShardBulkAction.performOnPrimary(
            bulkShardRequest,
            shard,
            null,
            threadPool::absoluteTimeInMillis,
            (update, shardId, listener) -> ActionListener.completeWith(listener, () -> {
                updates.add(update);
                // the second update is the combined one, the third one is the update of the same operation alone
                if (updates.size() == 2 || (updates.size() == 3 && ownUpdateFails)) {
                    throw randomBoolean()
                        ? new IllegalArgumentException("failed to update the mappings")
                        : new MapperParsingException("failed to update the mappings");
                }
                shard.mapperService().merge(MapperService.SINGLE_MAPPING_NAME, update, MapperService.MergeReason.MAPPING_AUTO_UPDATE);
                return null;
            }),
            (listener, mappingVersion) -> listener.onResponse(null),
            new LatchedActionListener<>(ActionTestUtils.assertNoFailureListener(result -> {}), latch),
            threadPool.executor(Names.WRITE)
        );
        latch.await();

        assertThat(updates.size(), equalTo(numDocs + 1));
        for (int i = 0; i < numDocs; i++) {
            Map<String, Object> update = XContentHelper.convertToMap(updates.get(i == 0 ? 0 : i + 1).uncompressed(), false).v2();
            assertThat(XContentMapValues.extractValue("_doc.properties", update), equalTo(Map.of("field_" + i, Map.of("type", "long"))));
            boolean failed = ownUpdateFails && i == 1;
            assertThat(items[i].getPrimaryResponse().isFailed(), equalTo(failed));
            assertThat(shard.mapperService().fieldType("field_" + i), failed ? nullValue() : notNullValue());
        }
        assertDocCount(shard, ownUpdateFails ? numDocs - 1 : numDocs);
        closeShards(shard);
    }

    /**
     * The update of several operations fails for a reason that its content has nothing to do with, so the operation fails without
     * sending its own update, which would fail the same way. The following operations send their own update when their turn comes.
     */
    public void testFailureToSendCombinedUpdate() throws Exception {
        IndexShard shard = newStartedShard(
            true,
            Settings.builder().put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true).build()
        );
        int numDocs = between(3, 20);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, new IndexRequest("index").id("id_" + i).source(Requests.INDEX_CONTENT_TYPE, "field_" + i, i));
        }
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);
        Exception failure = randomFrom(
            new ClusterBlockException(Set.of(Metadata.CLUSTER_READ_ONLY_BLOCK)),
            new ProcessClusterEventTimeoutException(TimeValue.timeValueSeconds(30), "put-mapping"),
            new NodeClosedException(DiscoveryNodeUtils.create("node"))
        );
        List<CompressedXContent> updates = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);
        TransportShardBulkAction.performOnPrimary(
            bulkShardRequest,
            shard,
            null,
            threadPool::absoluteTimeInMillis,
            (update, shardId, listener) -> ActionListener.completeWith(listener, () -> {
                updates.add(update);
                // the second update is the combined one
                if (updates.size() == 2) {
                    throw failure;
                }
                shard.mapperService().merge(MapperService.SINGLE_MAPPING_NAME, update, MapperService.MergeReason.MAPPING_AUTO_UPDATE);
                return null;
            }),
            (listener, mappingVersion) -> listener.onResponse(null),
            new LatchedActionListener<>(ActionTestUtils.assertNoFailureListener(result -> {}), latch),
            threadPool.executor(Names.WRITE)
        );
        latch.await();

        assertThat(updates.size(), equalTo(numDocs));
        assertThat(items[1].getPrimaryResponse().isFailed(), equalTo(true));
        assertThat(items[1].getPrimaryResponse().getFailure().getCause(), sameInstance(failure));
        for (int i = 0; i < numDocs; i++) {
            if (i != 1) {
                Map<String, Object> update = XContentHelper.convertToMap(updates.get(i).uncompressed(), false).v2();
                assertThat(
                    XContentMapValues.extractValue("_doc.properties", update),
                    equalTo(Map.of("field_" + i, Map.of("type", "long")))
                );
                assertThat(items[i].getPrimaryResponse().isFailed(), equalTo(false));
            }
            assertThat(shard.mapperService().fieldType("field_" + i), i == 1 ? nullValue() : notNullValue());
        }
        assertDocCount(shard, numDocs - 1);
        closeShards(shard);
    }

    /**
     * Executes the items on the primary, applying the requested mapping updates directly to the mappings of the shard.
     *
     * @return the mapping updates that were requested
     */
    private List<CompressedXContent> performOnPrimaryApplyingMappingUpdates(IndexShard shard, BulkItemRequest[] items) throws Exception {
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);
        List<CompressedXContent> updates = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);
        TransportShardBulkAction.performOnPrimary(
            bulkShardRequest,
            shard,
            null,
            threadPool::absoluteTimeInMillis,
            (update, shardId, listener) -> {
                updates.add(update);
                ActionListener.completeWith(listener, () -> {
                    shard.mapperService().merge(MapperService.SINGLE_MAPPING_NAME, update, MapperService.MergeReason.MAPPING_AUTO_UPDATE);
                    return null;
                });
            },
            (listener, mappingVersion) -> listener.onResponse(null),
            new LatchedActionListener<>(ActionTestUtils.assertNoFailureListener(result -> {}), latch),
            threadPool.executor(Names.WRITE)
        );
        latch.await();
        return updates;
    }

    public void testForceExecutionOnRejectionAfterMappingUpdate() throws Exception {
        TestThreadPool rejectingThreadPool = new TestThreadPool(
            "TransportShardBulkActionTests#testForceExecutionOnRejectionAfterMappingUpdate",
            Settings.builder()
                .put("thread_pool." + ThreadPool.Names.WRITE + ".size", 1)
                .put("thread_pool." + ThreadPool.Names.WRITE + ".queue_size", 1)
                .build()
        );
        CyclicBarrier cyclicBarrier = new CyclicBarrier(2);
        rejectingThreadPool.executor(ThreadPool.Names.WRITE).execute(() -> {
            try {
                cyclicBarrier.await();
                logger.info("blocking the write executor");
                cyclicBarrier.await();
                logger.info("unblocked the write executor");
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        try {
            cyclicBarrier.await();
            // Place a task in the queue to block next enqueue
            rejectingThreadPool.executor(ThreadPool.Names.WRITE).execute(() -> {});

            BulkItemRequest[] items = new BulkItemRequest[2];
            DocWriteRequest<IndexRequest> writeRequest1 = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "foo", 1);
            DocWriteRequest<IndexRequest> writeRequest2 = new IndexRequest("index").id("id")
                .source(Requests.INDEX_CONTENT_TYPE, "foo", "bar");
            items[0] = new BulkItemRequest(0, writeRequest1);
            items[1] = new BulkItemRequest(1, writeRequest2);
            BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

            Engine.IndexResult mappingUpdate = new Engine.IndexResult(DynamicMappingUpdate.INITIAL, "id");
            Translog.Location resultLocation1 = new Translog.Location(42, 36, 36);
            Translog.Location resultLocation2 = new Translog.Location(42, 42, 42);
            Engine.IndexResult success1 = new FakeIndexResult(1, 1, 10, true, resultLocation1, "id");
            Engine.IndexResult success2 = new FakeIndexResult(1, 1, 13, true, resultLocation2, "id");

            // merged mapping source needs to be different from previous one for the master node to be invoked
            MapperService mapperService = mock(MapperService.class);
            DocumentMapper mergedDoc = mock(DocumentMapper.class);
            when(mapperService.merge(any(), any(CompressedXContent.class), any())).thenReturn(mergedDoc);
            when(mergedDoc.mappingSource()).thenReturn(CompressedXContent.fromJSON("{}"));

            IndexShard shard = mockShard(null, mapperService);
            when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
                success1,
                mappingUpdate,
                success2
            );
            ShardRouting shardRouting = newShardRouting(ShardRouting.Role.DEFAULT);
            when(shard.routingEntry()).thenReturn(shardRouting);
            addMockCloseImplementation(shard);

            randomlySetIgnoredPrimaryResponse(items[0]);

            AtomicInteger updateCalled = new AtomicInteger();

            final CountDownLatch latch = new CountDownLatch(1);
            TransportShardBulkAction.performOnPrimary(
                bulkShardRequest,
                shard,
                null,
                rejectingThreadPool::absoluteTimeInMillis,
                (update, shardId, listener) -> {
                    // There should indeed be a mapping update
                    assertNotNull(update);
                    updateCalled.incrementAndGet();
                    listener.onResponse(null);
                    try {
                        // Release blocking task now that the continue write execution has been rejected and
                        // the finishRequest execution has been force enqueued
                        cyclicBarrier.await();
                    } catch (InterruptedException | BrokenBarrierException e) {
                        throw new IllegalStateException(e);
                    }
                },
                (listener, mappingVersion) -> listener.onResponse(null),
                new LatchedActionListener<>(ActionTestUtils.assertNoFailureListener(result ->
                // Assert that we still need to fsync the location that was successfully written
                assertThat(((WritePrimaryResult<BulkShardRequest, BulkShardResponse>) result).location, equalTo(resultLocation1))), latch),
                rejectingThreadPool.executor(Names.WRITE)
            );
            latch.await();

            assertThat("mappings were \"updated\" once", updateCalled.get(), equalTo(1));

            verify(shard, times(2)).applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean());

            BulkItemResponse primaryResponse1 = bulkShardRequest.items()[0].getPrimaryResponse();
            assertThat(primaryResponse1.getItemId(), equalTo(0));
            assertThat(primaryResponse1.getId(), equalTo("id"));
            assertThat(primaryResponse1.getOpType(), equalTo(DocWriteRequest.OpType.INDEX));
            assertFalse(primaryResponse1.isFailed());
            assertThat(primaryResponse1.getResponse().status(), equalTo(RestStatus.CREATED));
            assertThat(primaryResponse1.getResponse().getSeqNo(), equalTo(10L));

            BulkItemResponse primaryResponse2 = bulkShardRequest.items()[1].getPrimaryResponse();
            assertThat(primaryResponse2.getItemId(), equalTo(1));
            assertThat(primaryResponse2.getId(), equalTo("id"));
            assertThat(primaryResponse2.getOpType(), equalTo(DocWriteRequest.OpType.INDEX));
            assertTrue(primaryResponse2.isFailed());
            assertNull(primaryResponse2.getResponse());
            assertEquals(primaryResponse2.status(), RestStatus.TOO_MANY_REQUESTS);
            assertThat(primaryResponse2.getFailure().getCause(), instanceOf(EsRejectedExecutionException.class));

            closeShards(shard);
        } finally {
            rejectingThreadPool.shutdownNow();
        }
    }

    public void testPerformOnPrimaryReportsBulkStats() throws Exception {
        IndexShard shard = newStartedShard(true);
        BulkItemRequest[] items = new BulkItemRequest[5];
        for (int i = 0; i < items.length; i++) {
            DocWriteRequest<IndexRequest> writeRequest = new IndexRequest("index").id("id_" + i)
                // we need to induce mapping updates because it's on the mapping update code path where introduce delays to make sure the
                // average operation time is gt 1ms (so we can assert it's *always* gt 0)
                .source(Requests.INDEX_CONTENT_TYPE, "foo" + i, "bar")
                .opType(DocWriteRequest.OpType.INDEX);
            items[i] = new BulkItemRequest(i, writeRequest);
        }
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        final CountDownLatch latch = new CountDownLatch(1);
        TransportShardBulkAction.performOnPrimary(
            bulkShardRequest,
            shard,
            null,
            threadPool::absoluteTimeInMillis,
            (update, shardId, listener) -> {
                try {
                    // delay the operation so our time stats are always GT 0
                    Thread.sleep(100);
                } catch (InterruptedException ignored) {} finally {
                    listener.onResponse(null);
                }
            },
            (listener, mappingVersion) -> listener.onFailure(new IllegalStateException("no failure expected")),
            new LatchedActionListener<>(ActionTestUtils.assertNoFailureListener(result -> {
                try {
                    BulkStats bulkStats = shard.bulkStats();
                    assertThat(bulkStats.getTotalOperations(), greaterThan(0L));
                    assertThat(bulkStats.getTotalTimeInMillis(), greaterThan(0L));
                    assertThat(bulkStats.getAvgTimeInMillis(), greaterThan(0L));
                    assertThat(bulkStats.getAvgSizeInBytes(), greaterThan(0L));

                } finally {
                    closeShards(shard);
                }
            }), latch),
            threadPool.executor(Names.WRITE)
        );

        latch.await();
    }

    public void testNoopMappingUpdateInfiniteLoopPrevention() throws Exception {
        Engine.IndexResult mappingUpdate = new Engine.IndexResult(DynamicMappingUpdate.INITIAL, "id");

        MapperService mapperService = mock(MapperService.class);
        stubMappings(mapperService, MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD));

        IndexShard shard = mockShard(null, mapperService);
        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
            mappingUpdate
        );

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "field", "value"),
                randomBoolean() ? DocWriteResponse.Result.CREATED : DocWriteResponse.Result.UPDATED,
                Collections.singletonMap("field", "value"),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] {
            new BulkItemRequest(0, new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value")) };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        AssertionError error = expectThrows(
            AssertionError.class,
            () -> TransportShardBulkAction.performOnPrimary(
                bulkShardRequest,
                shard,
                updateHelper,
                threadPool::absoluteTimeInMillis,
                (update, shardId, listener) -> fail("the master should not be contacted as the operation yielded a noop mapping update"),
                (listener, mappingVersion) -> listener.onResponse(null),
                ActionTestUtils.assertNoFailureListener(result -> {}),
                threadPool.executor(Names.WRITE)
            )
        );
        assertThat(
            error.getMessage(),
            equalTo(
                "On retry, this indexing request resulted in another noop mapping update."
                    + " Failing the indexing operation to prevent an infinite retry loop."
            )
        );
    }

    public void testNoopMappingUpdateSuccessOnRetry() throws Exception {
        Engine.IndexResult mappingUpdate = new Engine.IndexResult(DynamicMappingUpdate.INITIAL, "id");
        Translog.Location resultLocation = new Translog.Location(42, 42, 42);
        Engine.IndexResult successfulResult = new FakeIndexResult(1, 1, 10, true, resultLocation, "id");

        MapperService mapperService = mock(MapperService.class);
        // on the second invocation, the mappings have changed again, with the mapping version still unchanged because it is published
        // after the mappings, so that the second mapping update attempt doesn't trigger the infinite loop prevention
        stubMappings(
            mapperService,
            MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD),
            MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD)
        );

        IndexShard shard = mockShard(null, mapperService);
        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
            // on the first invocation, return a result that attempts a mapping update
            // the mapping update will be a noop and the operation is retired without contacting the master
            mappingUpdate,
            // the second invocation also returns a mapping update result
            // this doesn't trigger the infinite loop detection because MapperService#mappingLookup returns different mappings
            mappingUpdate,
            // on the third attempt, return a successful result, indicating that no mapping update needs to be executed
            successfulResult
        );
        ShardRouting shardRouting = newShardRouting(ShardRouting.Role.DEFAULT);
        when(shard.routingEntry()).thenReturn(shardRouting);

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "field", "value"),
                randomBoolean() ? DocWriteResponse.Result.CREATED : DocWriteResponse.Result.UPDATED,
                Collections.singletonMap("field", "value"),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] {
            new BulkItemRequest(0, new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value")) };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        final CountDownLatch latch = new CountDownLatch(1);
        TransportShardBulkAction.performOnPrimary(
            bulkShardRequest,
            shard,
            updateHelper,
            threadPool::absoluteTimeInMillis,
            (update, shardId, listener) -> fail("the master should not be contacted as the operation yielded a noop mapping update"),
            (listener, mappingVersion) -> listener.onFailure(new IllegalStateException("no failure expected")),
            new LatchedActionListener<>(ActionTestUtils.assertNoFailureListener(result -> {
                BulkItemResponse primaryResponse = result.replicaRequest().items()[0].getPrimaryResponse();
                assertFalse(primaryResponse.isFailed());
            }), latch),
            threadPool.executor(Names.WRITE)
        );

        latch.await();
        verify(mapperService, Mockito.atLeast(2)).documentMapper();
    }

    /**
     * When the mappings changed for an unrelated reason while the document was parsed, the document is parsed again, and the update
     * that it still needs is the one that is sent to the master.
     */
    public void testStaleMappingUpdateIsRecomputedAndSentToTheMasterIfStillNeeded() throws Exception {
        MappingLookup afterUnrelatedChange = MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD);
        CompressedXContent stillNeeded = new CompressedXContent("""
            {"_doc":{"properties":{"field":{"type":"keyword"}}}}
            """);
        Engine.IndexResult staleUpdate = new Engine.IndexResult(DynamicMappingUpdate.INITIAL, "id");
        Engine.IndexResult recomputedUpdate = new Engine.IndexResult(
            new DynamicMappingUpdate(stillNeeded, afterUnrelatedChange.cacheKey()),
            "id"
        );
        Engine.IndexResult successfulResult = new FakeIndexResult(1, 1, 10, true, new Translog.Location(42, 42, 42), "id");

        MapperService mapperService = mock(MapperService.class);
        stubMappings(mapperService, afterUnrelatedChange);

        IndexShard shard = mockShard(null, mapperService);
        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
            // parsed against mappings that have been replaced since: stale, so the document is parsed again without the master
            staleUpdate,
            // parsed against the current mappings, so the update is still needed
            recomputedUpdate,
            // parsed again once the master has applied the update
            successfulResult
        );
        when(shard.routingEntry()).thenReturn(newShardRouting(ShardRouting.Role.DEFAULT));

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "field", "value"),
                randomBoolean() ? DocWriteResponse.Result.CREATED : DocWriteResponse.Result.UPDATED,
                Collections.singletonMap("field", "value"),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] {
            new BulkItemRequest(0, new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value")) };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        List<CompressedXContent> sentToMaster = new ArrayList<>();
        final CountDownLatch latch = new CountDownLatch(1);
        TransportShardBulkAction.performOnPrimary(
            bulkShardRequest,
            shard,
            updateHelper,
            threadPool::absoluteTimeInMillis,
            (update, shardId, listener) -> {
                sentToMaster.add(update);
                listener.onResponse(null);
            },
            (listener, mappingVersion) -> listener.onResponse(null),
            new LatchedActionListener<>(ActionTestUtils.assertNoFailureListener(result -> {
                BulkItemResponse primaryResponse = result.replicaRequest().items()[0].getPrimaryResponse();
                assertFalse(primaryResponse.isFailed());
            }), latch),
            threadPool.executor(Names.WRITE)
        );

        latch.await();
        assertThat(sentToMaster, contains(stillNeeded));
    }

    private static final CompressedXContent NEEDED_UPDATE = compressed("""
        {"_doc":{"properties":{"field":{"type":"keyword"}}}}
        """);

    /**
     * Makes the mapper service return the mappings in the order given, and the last ones from then on.
     * The mapper and the lookup are stubbed together because the code under test reads the mapper and
     * derives the lookup from it.
     */
    private static void stubMappings(MapperService mapperService, MappingLookup... lookups) {
        final DocumentMapper[] mappers = Arrays.stream(lookups).map(lookup -> {
            final DocumentMapper mapper = mock(DocumentMapper.class);
            when(mapper.mappers()).thenReturn(lookup);
            return mapper;
        }).toArray(DocumentMapper[]::new);
        when(mapperService.documentMapper()).thenReturn(mappers[0], Arrays.copyOfRange(mappers, 1, mappers.length));
        when(mapperService.mappingLookup()).thenReturn(lookups[0], Arrays.copyOfRange(lookups, 1, lookups.length));
    }

    private static CompressedXContent compressed(String source) {
        try {
            return new CompressedXContent(source);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * Executes an item whose document needs a dynamic mapping update, against mappings that the update was made from, and returns the
     * response of the item. The shard returns the results in order, the last one being returned from then on.
     */
    private BulkItemResponse performItemNeedingMappingUpdate(
        MapperService mapperService,
        MappingUpdatePerformer mappingUpdater,
        Engine.IndexResult... results
    ) throws Exception {
        return performItemNeedingMappingUpdate(
            mapperService,
            mappingUpdater,
            (listener, mappingVersion) -> listener.onResponse(null),
            results
        );
    }

    private BulkItemResponse performItemNeedingMappingUpdate(
        MapperService mapperService,
        MappingUpdatePerformer mappingUpdater,
        ObjLongConsumer<ActionListener<Void>> waitForMappingUpdate,
        Engine.IndexResult... results
    ) throws Exception {
        IndexShard shard = mockShard(null, mapperService);
        when(shard.applyIndexOperationOnPrimary(anyLong(), any(), any(), anyLong(), anyLong(), anyLong(), anyBoolean())).thenReturn(
            results[0],
            Arrays.copyOfRange(results, 1, results.length)
        );
        when(shard.routingEntry()).thenReturn(newShardRouting(ShardRouting.Role.DEFAULT));

        UpdateHelper updateHelper = mock(UpdateHelper.class);
        when(updateHelper.prepare(any(), eq(shard), any(), any(), any(), anyBoolean())).thenReturn(
            new UpdateHelper.Result(
                new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE, "field", "value"),
                randomBoolean() ? DocWriteResponse.Result.CREATED : DocWriteResponse.Result.UPDATED,
                Collections.singletonMap("field", "value"),
                Requests.INDEX_CONTENT_TYPE
            )
        );

        BulkItemRequest[] items = new BulkItemRequest[] {
            new BulkItemRequest(0, new UpdateRequest("index", "id").doc(Requests.INDEX_CONTENT_TYPE, "field", "value")) };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        final BulkItemResponse[] response = new BulkItemResponse[1];
        final CountDownLatch latch = new CountDownLatch(1);
        TransportShardBulkAction.performOnPrimary(
            bulkShardRequest,
            shard,
            updateHelper,
            threadPool::absoluteTimeInMillis,
            mappingUpdater,
            waitForMappingUpdate,
            new LatchedActionListener<>(
                ActionTestUtils.assertNoFailureListener(result -> response[0] = result.replicaRequest().items()[0].getPrimaryResponse()),
                latch
            ),
            threadPool.executor(Names.WRITE)
        );
        latch.await();
        return response[0];
    }

    private static Engine.IndexResult neededUpdateAgainst(MappingLookup mappings) {
        return new Engine.IndexResult(new DynamicMappingUpdate(NEEDED_UPDATE, mappings.cacheKey()), "id");
    }

    private static Engine.IndexResult successfulIndexResult() {
        return new FakeIndexResult(1, 1, 10, true, new Translog.Location(42, 42, 42), "id");
    }

    public void testUpdateThatFailsStrictValidationFailsTheItemWithoutContactingTheMaster() throws Exception {
        MappingLookup mappings = MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD);
        MapperService mapperService = mock(MapperService.class);
        stubMappings(mapperService, mappings);
        when(mapperService.validateDynamicMappingUpdate(any(DocumentMapper.class), eq(NEEDED_UPDATE))).thenThrow(
            new MapperParsingException("rejected by the primary")
        );

        BulkItemResponse response = performItemNeedingMappingUpdate(
            mapperService,
            (update, shardId, listener) -> fail("the master should not be contacted for an update that fails validation"),
            neededUpdateAgainst(mappings)
        );

        assertTrue(response.isFailed());
        assertThat(response.getFailure().getCause(), instanceOf(MapperParsingException.class));
        verify(mapperService, never()).onDynamicMappingUpdateRejected();
    }

    public void testUpdateThatStrictValidationFindsToChangeNothingIsRetriedWithoutContactingTheMaster() throws Exception {
        MappingLookup mappings = MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD);
        MapperService mapperService = mock(MapperService.class);
        stubMappings(mapperService, mappings);
        when(mapperService.validateDynamicMappingUpdate(any(DocumentMapper.class), eq(NEEDED_UPDATE))).thenReturn(true);

        BulkItemResponse response = performItemNeedingMappingUpdate(
            mapperService,
            (update, shardId, listener) -> fail("the master should not be contacted for an update that changes nothing"),
            neededUpdateAgainst(mappings),
            successfulIndexResult()
        );

        assertFalse(response.isFailed());
    }

    /**
     * Every decision about an item is made from one snapshot of the mappings. When the mappings are newer than the ones that the item
     * was retried against, strict validation finds that the update changes nothing against the newer mappings, and the retry is for
     * those, so it must not look like a repeat of the last one.
     */
    public void testStrictValidationAgainstNewerMappingsThanTheLastRetryIsNotARepeatedRetry() throws Exception {
        MappingLookup retriedAgainst = MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD);
        MappingLookup newer = MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD);
        MapperService mapperService = mock(MapperService.class);
        // each attempt takes a snapshot of the mappings, the second after they have changed
        stubMappings(mapperService, retriedAgainst, newer);
        when(mapperService.validateDynamicMappingUpdate(any(DocumentMapper.class), eq(NEEDED_UPDATE))).thenReturn(true);

        BulkItemResponse response = performItemNeedingMappingUpdate(
            mapperService,
            (update, shardId, listener) -> fail("the master should not be contacted for an update that changes nothing"),
            neededUpdateAgainst(retriedAgainst),
            neededUpdateAgainst(newer),
            successfulIndexResult()
        );

        assertFalse(response.isFailed());
    }

    public void testMasterRejectingAnUpdateSwitchesOnStrictValidation() throws Exception {
        MappingLookup mappings = MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD);
        MapperService mapperService = mock(MapperService.class);
        stubMappings(mapperService, mappings);
        Exception rejection = randomFrom(new IllegalArgumentException("conflict"), new MapperParsingException("invalid"));

        BulkItemResponse response = performItemNeedingMappingUpdate(
            mapperService,
            (update, shardId, listener) -> listener.onFailure(rejection),
            neededUpdateAgainst(mappings)
        );

        assertTrue(response.isFailed());
        verify(mapperService).onDynamicMappingUpdateRejected();
        verify(mapperService, never()).onDynamicMappingUpdateAccepted();
    }

    public void testFailureToReachTheMasterDoesNotSwitchOnStrictValidation() throws Exception {
        MappingLookup mappings = MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD);
        MapperService mapperService = mock(MapperService.class);
        stubMappings(mapperService, mappings);

        BulkItemResponse response = performItemNeedingMappingUpdate(
            mapperService,
            (update, shardId, listener) -> listener.onFailure(new ElasticsearchException("no master")),
            neededUpdateAgainst(mappings)
        );

        assertTrue(response.isFailed());
        verify(mapperService, never()).onDynamicMappingUpdateRejected();
    }

    public void testTimeoutWaitingForAnAcceptedUpdateIsLoggedWithTheUpdate() throws Exception {
        MappingLookup mappings = MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD);
        MapperService mapperService = mock(MapperService.class);
        stubMappings(mapperService, mappings);

        try (var mockLog = MockLog.capture(TransportShardBulkAction.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "timeout",
                    TransportShardBulkAction.class.getCanonicalName(),
                    Level.WARN,
                    "timed out waiting for the mapping version to change after the master accepted a dynamic mapping update"
                )
            );
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "update",
                    TransportShardBulkAction.class.getCanonicalName(),
                    Level.WARN,
                    "\"field\":{\"type\":\"keyword\"}"
                )
            );

            BulkItemResponse response = performItemNeedingMappingUpdate(
                mapperService,
                (update, shardId, listener) -> listener.onResponse(null),
                (listener, mappingVersion) -> listener.onFailure(new TransportShardBulkAction.MappingUpdateTimeoutException()),
                neededUpdateAgainst(mappings)
            );

            assertTrue(response.isFailed());
            // the marker stays inside the primary: the item fails with a plain MapperException, which is what is sent on
            assertSame(MapperException.class, response.getFailure().getCause().getClass());
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testOtherFailuresWaitingForAnAcceptedUpdateAreNotLogged() throws Exception {
        MappingLookup mappings = MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD);
        MapperService mapperService = mock(MapperService.class);
        stubMappings(mapperService, mappings);

        try (var mockLog = MockLog.capture(TransportShardBulkAction.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no timeout",
                    TransportShardBulkAction.class.getCanonicalName(),
                    Level.WARN,
                    "timed out waiting for the mapping version to change"
                )
            );

            BulkItemResponse response = performItemNeedingMappingUpdate(
                mapperService,
                (update, shardId, listener) -> listener.onResponse(null),
                // a MapperException that is not the timeout does not count as one
                (listener, mappingVersion) -> listener.onFailure(
                    randomBoolean() ? new MapperException("not a timeout") : new ElasticsearchException("node closing")
                ),
                neededUpdateAgainst(mappings)
            );

            assertTrue(response.isFailed());
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testMasterAcceptingAnUpdateSwitchesOffStrictValidation() throws Exception {
        MappingLookup mappings = MappingLookup.fromMapping(Mapping.EMPTY, IndexMode.STANDARD);
        MapperService mapperService = mock(MapperService.class);
        stubMappings(mapperService, mappings);

        BulkItemResponse response = performItemNeedingMappingUpdate(
            mapperService,
            (update, shardId, listener) -> listener.onResponse(null),
            neededUpdateAgainst(mappings),
            successfulIndexResult()
        );

        assertFalse(response.isFailed());
        verify(mapperService).onDynamicMappingUpdateAccepted();
        verify(mapperService, never()).onDynamicMappingUpdateRejected();
    }

    private IndexShard mockShard(IndexSettings indexSettings, MapperService mapperService) {
        IndexShard shard = mock(IndexShard.class);
        when(shard.shardId()).thenReturn(shardId);
        when(shard.getBulkOperationListener()).thenReturn(mock(ShardBulkStats.class));
        when(shard.getFailedIndexResult(any(Exception.class), anyLong(), anyString())).thenCallRealMethod();

        if (indexSettings != null) {
            when(shard.indexSettings()).thenReturn(indexSettings);
        } else {
            IndexSettings defaultIndexSettings = new IndexSettings(indexMetadata(null), Settings.EMPTY);
            when(shard.indexSettings()).thenReturn(defaultIndexSettings);
        }

        if (mapperService != null) {
            when(shard.mapperService()).thenReturn(mapperService);
            if (Mockito.mockingDetails(mapperService).isMock()) {
                MockingDetails details = mockingDetails(mapperService);
                if (details.getStubbings()
                    .stream()
                    .map(Stubbing::getInvocation)
                    .noneMatch(i -> i.toString().contains(".mappingLookup()"))) {
                    // If the mappingLookup() method is not mocked, configure it to return an empty mapping
                    when(mapperService.mappingLookup()).thenReturn(MappingLookup.EMPTY);
                }
            }
        } else {
            // By default, create a mapper service that returns an empty mapping lookup
            MapperService defaultMapperService = mock(MapperService.class);
            when(defaultMapperService.mappingLookup()).thenReturn(MappingLookup.EMPTY);
            when(shard.mapperService()).thenReturn(defaultMapperService);
        }

        return shard;
    }

    private void randomlySetIgnoredPrimaryResponse(BulkItemRequest primaryRequest) {
        if (randomBoolean()) {
            // add a response to the request and thereby check that it is ignored for the primary.
            primaryRequest.setPrimaryResponse(
                BulkItemResponse.success(
                    0,
                    DocWriteRequest.OpType.INDEX,
                    new IndexResponse(shardId, "ignore-primary-response-on-primary", 42, 42, 42, false)
                )
            );
        }
    }

    /**
     * Fake IndexResult that has a settable translog location
     */
    static class FakeIndexResult extends Engine.IndexResult {

        private final Translog.Location location;

        protected FakeIndexResult(long version, long term, long seqNo, boolean created, Translog.Location location, String id) {
            super(version, term, seqNo, created, id);
            this.location = location;
        }

        @Override
        public Translog.Location getTranslogLocation() {
            return this.location;
        }
    }

    /**
     * Fake DeleteResult that has a settable translog location
     */
    static class FakeDeleteResult extends Engine.DeleteResult {

        private final Translog.Location location;

        protected FakeDeleteResult(long version, long term, long seqNo, boolean found, Translog.Location location, String id) {
            super(version, term, seqNo, found, id);
            this.location = location;
        }

        @Override
        public Translog.Location getTranslogLocation() {
            return this.location;
        }
    }

    public void testBulkIndexWithSeqNoDisabledPreservesRealSeqNo() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.DISABLE_SEQUENCE_NUMBERS.getKey(), true)
            .put(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey(), SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY)
            .build();
        IndexShard shard = newStartedShard(true, settings);

        BulkItemRequest[] items = new BulkItemRequest[1];
        IndexRequest writeRequest = new IndexRequest("index").id("id").source(Requests.INDEX_CONTENT_TYPE);
        items[0] = new BulkItemRequest(0, writeRequest);
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);

        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        TransportShardBulkAction.executeBulkItemRequest(
            context,
            null,
            threadPool::absoluteTimeInMillis,
            new NoopMappingUpdatePerformer(),
            (listener, mappingVersion) -> {},
            ASSERTING_DONE_LISTENER,
            DocumentParsingProvider.EMPTY_INSTANCE,
            threadPool.executor(Names.WRITE)
        );
        assertFalse(context.hasMoreOperationsToExecute());

        BulkItemResponse primaryResponse = bulkShardRequest.items()[0].getPrimaryResponse();
        assertFalse(primaryResponse.isFailed());
        assertThat(primaryResponse.getResponse().getSeqNo(), greaterThanOrEqualTo(0L));
        assertThat(primaryResponse.getResponse().getPrimaryTerm(), greaterThanOrEqualTo(1L));

        closeShards(shard);
    }

    /** Doesn't perform any mapping updates */
    public static class NoopMappingUpdatePerformer implements MappingUpdatePerformer {
        @Override
        public void updateMappings(CompressedXContent update, ShardId shardId, ActionListener<Void> listener) {
            listener.onResponse(null);
        }
    }

    /** Always throw the given exception */
    private class ThrowingMappingUpdatePerformer implements MappingUpdatePerformer {
        private final RuntimeException e;

        ThrowingMappingUpdatePerformer(RuntimeException e) {
            this.e = e;
        }

        @Override
        public void updateMappings(CompressedXContent update, ShardId shardId, ActionListener<Void> listener) {
            listener.onFailure(e);
        }
    }
}
