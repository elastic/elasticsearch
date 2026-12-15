/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingState;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;

public class ShardBulkSplitHelperTests extends ESTestCase {

    public void testSplitAndCombine() throws IOException {
        var numShards = randomIntBetween(1, 100);
        var settings = indexSettings(IndexVersion.current(), numShards, randomInt(5)).build();
        var indexMetadata = IndexMetadata.builder(randomAlphaOfLength(10)).settings(settings).build();
        var index = indexMetadata.getIndex();
        var projectMetadata = ProjectMetadata.builder(randomProjectIdOrDefault()).put(indexMetadata, randomBoolean()).build();
        var sourceShardId = new ShardId(index, randomInt(numShards - 1));

        // Item ids must be unique
        var bulkItemRequests = randomUnique(ESTestCase::randomInt, randomIntBetween(1, 1000)).stream()
            .map(i -> new BulkItemRequest(i, new TestWriteDocRequest(index, randomInt(numShards))))
            .toArray(BulkItemRequest[]::new);

        // Ensure that at least one item request goes to the source
        ((TestWriteDocRequest) randomFrom(bulkItemRequests).request()).shardId = sourceShardId;

        var originalRequest = new BulkShardRequest(
            sourceShardId,
            SplitShardCountSummary.fromInt(2),
            WriteRequest.RefreshPolicy.NONE,
            bulkItemRequests
        );

        // Split bulk shard request
        Map<ShardId, BulkShardRequest> splitBulkRequests = ShardBulkSplitHelper.splitRequests(originalRequest, projectMetadata);

        // Check that we got the same set of requests
        // The new bulk item requests are different instances but should have the same ids and doc requests
        Set<Tuple<Integer, TestWriteDocRequest>> itemRequestSet = splitBulkRequests.values()
            .stream()
            .flatMap(req -> Arrays.stream(req.items()))
            .map(item -> new Tuple<>(item.id(), (TestWriteDocRequest) item.request()))
            .collect(Collectors.toSet());
        Set<Tuple<Integer, TestWriteDocRequest>> originalRequestSet = Arrays.stream(bulkItemRequests)
            .map(item -> new Tuple<>(item.id(), (TestWriteDocRequest) item.request()))
            .collect(Collectors.toSet());
        assertEquals(originalRequestSet, itemRequestSet);

        final var shardException = new Exception("failed shard request");
        Map<ShardId, Tuple<BulkShardResponse, Exception>> bulkShardResponses = new HashMap<>();
        Map<Integer, BulkItemResponse> itemResponsesById = new HashMap<>();

        // Fabricate some results for the requests
        splitBulkRequests.forEach((shardId, bulkShardRequest) -> {
            if (randomBoolean()) {
                // Fail shard request
                bulkShardResponses.put(shardId, new Tuple<>(null, shardException));
            } else {
                BulkItemResponse[] responses = Arrays.stream(bulkShardRequest.items()).map(request -> {
                    BulkItemResponse response = BulkItemResponse.success(
                        request.id(),
                        randomFrom(DocWriteRequest.OpType.values()),
                        new IndexResponse(shardId, UUID.randomUUID().toString(), randomInt(), randomLong(), randomLong(), randomBoolean())
                    );
                    itemResponsesById.put(request.id(), response);
                    return response;
                }).toArray(BulkItemResponse[]::new);
                bulkShardResponses.put(shardId, new Tuple<>(new BulkShardResponse(shardId, responses), null));
            }
        });

        // Combine bulk shard responses
        Tuple<BulkShardResponse, Exception> combinedResult = ShardBulkSplitHelper.combineResponses(
            originalRequest,
            splitBulkRequests,
            bulkShardResponses
        );
        assertNull(combinedResult.v2());
        BulkShardResponse bulkShardResponse = combinedResult.v1();

        assertEquals(originalRequest.items().length, bulkShardResponse.getResponses().length);
        for (int i = 0; i < originalRequest.items().length; i++) {
            BulkItemRequest bulkItemRequest = originalRequest.items()[i];
            BulkItemResponse bulkItemResponse = bulkShardResponse.getResponses()[i];
            assertEquals(bulkItemRequest.id(), bulkItemResponse.getItemId());

            var docRequest = (TestWriteDocRequest) bulkItemRequest.request();
            Tuple<BulkShardResponse, Exception> expectedResponse = bulkShardResponses.get(docRequest.shardId);
            if (expectedResponse.v2() != null) {
                assertTrue(bulkItemResponse.isFailed());
                assertSame(bulkItemResponse.getFailure().getCause(), shardException);
            } else {
                assertEquals(itemResponsesById.get(bulkItemRequest.id()), bulkItemResponse);
            }
        }
    }

    public void testSplitBatchRequest() throws IOException {
        splitBatchRequest(between(1, 30), between(1, 30));
    }

    public void testSplitBatchRequestSourceOnly() throws IOException {
        splitBatchRequest(between(1, 30), 0);
    }

    public void testSplitBatchRequestTargetOnly() throws IOException {
        splitBatchRequest(0, between(1, 30));
    }

    private void splitBatchRequest(int numSourceItems, int numTargetItems) throws IOException {
        final var unsplit = IndexMetadata.builder(randomIndexName()).settings(indexSettings(IndexVersion.current(), 1, 0)).build();
        final var reshardingMetadata = IndexReshardingMetadata.newSplitByMultiple(1, 2)
            .transitionSplitTargetToNewState(new ShardId(unsplit.getIndex(), 1), IndexReshardingState.Split.TargetShardState.HANDOFF);
        final var indexMetadata = IndexMetadata.builder(unsplit)
            .reshardingMetadata(reshardingMetadata)
            .reshardAddShards(2)
            .setRoutingNumShards(2)
            .build();

        IndexRouting routing = IndexRouting.fromIndexMetadata(indexMetadata);
        List<Integer> shardForRow = new ArrayList<>();
        final var sourceShardId = new ShardId(indexMetadata.getIndex(), 0);
        final var targetShardId = new ShardId(indexMetadata.getIndex(), 1);
        shardForRow.addAll(Collections.nCopies(numSourceItems, sourceShardId.id()));
        shardForRow.addAll(Collections.nCopies(numTargetItems, targetShardId.id()));
        Collections.shuffle(shardForRow, random());

        BulkShardRequest request;
        Map<Integer, Map<String, Object>> documentByItemId = new HashMap<>();
        Map<Integer, Integer> shardByItemId = new HashMap<>();

        BulkItemRequest[] items = new BulkItemRequest[shardForRow.size()];
        List<BytesReference> sources = new ArrayList<>(items.length);
        for (int row = 0; row < items.length; row++) {
            String id;
            do {
                id = randomAlphaOfLength(10);
            } while (routing.indexShard(new IndexRequest().id(id)) != shardForRow.get(row));
            // itemId that isn't rowid but is ascending and has gaps
            int itemId = 10 + 3 * row;
            BytesReference source = randomDocument(row);
            sources.add(source);
            documentByItemId.put(itemId, XContentHelper.convertToMap(source, false, XContentType.JSON).v2());
            shardByItemId.put(itemId, shardForRow.get(row));
            items[row] = new BulkItemRequest(itemId, new IndexRequest(indexMetadata.getIndex().getName()).id(id));
        }

        try (EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON)) {
            for (int row = 0; row < items.length; row++) {
                ((IndexRequest) items[row].request()).indexSource().setSourceRow(batch, row, XContentType.JSON);
            }
            BulkShardRequest sent = new BulkShardRequest(
                sourceShardId,
                SplitShardCountSummary.fromInt(indexMetadata.getReshardingMetadata().shardCountBefore()),
                WriteRequest.RefreshPolicy.NONE,
                items
            );
            sent.setBulkShardBatch(new BulkShardBatch(batch));

            // simulate sending the shard request over the wire from the coordinator (and drop ref to batch closed by try)
            request = copyWriteable(sent, writableRegistry(), BulkShardRequest::new);
        }

        Map<ShardId, BulkShardRequest> split = ShardBulkSplitHelper.splitRequests(
            request,
            ProjectMetadata.builder(randomProjectIdOrDefault()).put(indexMetadata, false).build()
        );

        if (numTargetItems == 0) {
            assertThat(split.keySet(), equalTo(Set.of(sourceShardId)));
        } else if (numSourceItems == 0) {
            assertThat(split.keySet(), equalTo(Set.of(targetShardId)));
        } else {
            assertThat(split.keySet(), equalTo(Set.of(sourceShardId, targetShardId)));
        }

        // What the primary runs in-process, without sending it anywhere: always the request for the source shard, and the one for the
        // target shard too when the target is on the same node. The wire round trip below can't check these objects, because it gives
        // the items of a request that it reads their rows by position, whatever rows they held.
        if (numTargetItems == 0) {
            // no item moves to the target, so nothing needs to change: the request is run as it is, batch included
            assertThat(split.get(sourceShardId), sameInstance(request));
        }

        // pre-forwarding validation for requests handled locally
        for (Map.Entry<ShardId, BulkShardRequest> entry : split.entrySet()) {
            final var batch = entry.getValue().getBulkShardBatch();
            for (BulkItemRequest item : entry.getValue().items()) {
                if (((IndexRequest) item.request()).indexSource().hasSourceRow()) {
                    assertThat(
                        "item ["
                            + item.id()
                            + "] of the request for shard "
                            + entry.getKey()
                            + " holds a row, but the request has no batch",
                        batch,
                        notNullValue()
                    );
                }
            }
            if (batch != null) {
                assertTrue(
                    "the rows of the batch of the request for shard " + entry.getKey() + " are not those of its items, in order",
                    BulkShardBatch.rowsAlignWithItems(batch.getBatch(), Arrays.asList(entry.getValue().items()))
                );
            }
        }

        Map<Integer, Map<String, Object>> delivered = new HashMap<>();
        for (Map.Entry<ShardId, BulkShardRequest> entry : split.entrySet()) {
            // copyWriteable to simulate forwarding to target
            final var splitRequest = copyWriteable(entry.getValue(), writableRegistry(), BulkShardRequest::new);
            for (BulkItemRequest item : splitRequest.items()) {
                assertThat(
                    "item [" + item.id() + "] was sent to the wrong shard",
                    entry.getKey().id(),
                    equalTo(shardByItemId.get(item.id()))
                );
            }

            Map<Integer, Map<String, Object>> documents = new HashMap<>();
            for (BulkItemRequest item : splitRequest.items()) {
                IndexRequest indexRequest = (IndexRequest) item.request();
                if (indexRequest.indexSource().hasSourceRow()) {
                    indexRequest.indexSource().ensureInlineSource(indexRequest.indexSource().sourceBatch().rowCursor());
                }
                assertThat("item [" + item.id() + "] reached its shard without a source", indexRequest.source().length(), greaterThan(0));
                documents.put(item.id(), XContentHelper.convertToMap(indexRequest.source(), false, indexRequest.getContentType()).v2());
            }
            assertThat(documents.keySet().size(), equalTo(entry.getValue().items().length));
            delivered.putAll(documents);
        }
        assertThat("every item must be delivered once, with its document", delivered, equalTo(documentByItemId));
    }

    private static BytesReference randomDocument(int seq) throws IOException {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject();
            builder.field("name", "doc-" + seq + "-" + randomAlphaOfLength(6));
            builder.field("count", randomIntBetween(0, 1_000_000));
            builder.field("flag", randomBoolean());
            builder.array("tags", randomAlphaOfLength(3), randomAlphaOfLength(4));
            builder.endObject();
            return BytesReference.bytes(builder);
        }
    }

    private static class TestWriteDocRequest extends IndexRequest {
        ShardId shardId;

        TestWriteDocRequest(Index index, int shardId) {
            super(index.getName());
            this.shardId = new ShardId(index, shardId);
            autoGenerateId();
        }

        @Override
        public int rerouteAtSourceDuringResharding(IndexRouting indexRouting) {
            return shardId.id();
        }
    }
}
