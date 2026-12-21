/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.PhraseQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.WriteRequest.RefreshPolicy;
import org.elasticsearch.action.update.UpdateResponse;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineException;
import org.elasticsearch.index.engine.EngineFactory;
import org.elasticsearch.index.engine.InternalEngine;
import org.elasticsearch.index.engine.MaxDocsEngineFactory;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardTestCase;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.plugins.internal.DocumentParsingProvider;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;

public class ShardBatchIndexerTests extends IndexShardTestCase {

    private static final String MAPPING = """
        {
          "dynamic": "strict",
          "properties": {
            "title":   { "type": "keyword" },
            "count":   { "type": "integer" },
            "tag":     { "type": "keyword" }
          }
        }""";

    private static final Settings SYNTHETIC_SOURCE_SETTINGS = indexSettings(IndexVersion.current(), 1, 0).put(
        "index.mapping.source.mode",
        "synthetic"
    ).build();

    private static final Settings STORED_SOURCE_SETTINGS = indexSettings(IndexVersion.current(), 1, 0).build();

    /**
     * COLUMNAR mode with synthetic recovery source. Synthetic recovery source satisfies
     * {@link org.elasticsearch.index.mapper.SourceFieldMapper#supportsColumnarParse} (only a size
     * estimate is stored, not the full source), while keeping recovery source enabled so that
     * {@code RecoverySourceHandler} can open a changes snapshot for replica recovery.
     */
    private static final Settings COLUMNAR_SETTINGS = indexSettings(IndexVersion.current(), 1, 0).put(
        IndexSettings.MODE.getKey(),
        IndexMode.COLUMNAR.getName()
    ).put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true).build();

    /** Keyword-only mapping used for columnar batch tests. */
    private static final String COLUMNAR_KEYWORD_MAPPING = """
        {
          "dynamic": "strict",
          "properties": {
            "title": { "type": "keyword" },
            "tag":   { "type": "keyword" }
          }
        }""";

    private final ShardBatchIndexer shardBatchIndexer = new ShardBatchIndexer(
        new BatchIndexingEnabled(ClusterSettings.createBuiltInClusterSettings()),
        new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY)),
        DocumentParsingProvider.EMPTY_INSTANCE
    );

    private final List<IndexShard> trackedShards = new ArrayList<>();

    @After
    public void closeTrackedShards() {
        for (IndexShard shard : trackedShards) {
            try {
                closeShardNoCheck(shard);
            } catch (Exception e) {
                // Shard may already have been closed by the test body — swallow so we still clean up the rest.
            }
        }
        trackedShards.clear();
    }

    private IndexShard newMappedPrimaryShard() throws IOException {
        return newMappedPrimaryShard(SYNTHETIC_SOURCE_SETTINGS);
    }

    private IndexShard newMappedPrimaryShard(Settings settings) throws IOException {
        IndexMetadata metadata = IndexMetadata.builder("index").putMapping(MAPPING).settings(settings).primaryTerm(0, 1).build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        trackedShards.add(shard);
        recoverShardFromStore(shard);
        return shard;
    }

    private IndexShard newMappedReplicaShard() throws IOException {
        return newMappedReplicaShard(SYNTHETIC_SOURCE_SETTINGS);
    }

    private IndexShard newMappedReplicaShard(Settings settings) throws IOException {
        IndexMetadata metadata = IndexMetadata.builder("index").putMapping(MAPPING).settings(settings).primaryTerm(0, 1).build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), false, "n1", metadata, null);
        trackedShards.add(shard);
        recoveryEmptyReplica(shard, true);
        return shard;
    }

    private static IndexRequest indexRequest(String id) {
        return new IndexRequest("index").id(id);
    }

    private static SourceBatch buildBatch(int numDocs) throws IOException {
        List<BytesReference> sources = new ArrayList<>(numDocs);
        for (int i = 0; i < numDocs; i++) {
            sources.add(new BytesArray("{\"title\":\"doc-" + i + "\",\"count\":" + i + ",\"tag\":\"batch\"}"));
        }
        return EscfEncoder.encode(sources, XContentType.JSON);
    }

    private IndexShard newColumnarPrimaryShard() throws IOException {
        return newColumnarPrimaryShardWithMapping(COLUMNAR_KEYWORD_MAPPING);
    }

    private IndexShard newColumnarPrimaryShardWithMapping(String mapping) throws IOException {
        IndexMetadata metadata = IndexMetadata.builder("index").putMapping(mapping).settings(COLUMNAR_SETTINGS).primaryTerm(0, 1).build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        trackedShards.add(shard);
        recoverShardFromStore(shard);
        return shard;
    }

    private IndexShard newColumnarPrimaryShard(EngineFactory engineFactory) throws IOException {
        IndexMetadata metadata = IndexMetadata.builder("index")
            .putMapping(COLUMNAR_KEYWORD_MAPPING)
            .settings(COLUMNAR_SETTINGS)
            .primaryTerm(0, 1)
            .build();
        ShardRouting routing = shardRoutingBuilder(new ShardId(metadata.getIndex(), 0), "n1", true, ShardRoutingState.INITIALIZING)
            .withRecoverySource(RecoverySource.EmptyStoreRecoverySource.INSTANCE)
            .build();
        IndexShard shard = newShard(routing, null, metadata, null, engineFactory);
        trackedShards.add(shard);
        recoverShardFromStore(shard);
        return shard;
    }

    private IndexShard newColumnarReplicaShard() throws IOException {
        IndexMetadata metadata = IndexMetadata.builder("index")
            .putMapping(COLUMNAR_KEYWORD_MAPPING)
            .settings(COLUMNAR_SETTINGS)
            .primaryTerm(0, 1)
            .build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), false, "n1", metadata, null);
        trackedShards.add(shard);
        recoveryEmptyReplica(shard, true);
        return shard;
    }

    /** Index request whose source only contains fields present in {@link #COLUMNAR_KEYWORD_MAPPING}. */
    private static IndexRequest columnarIndexRequest(String id) {
        return new IndexRequest("index").id(id).source(XContentType.JSON, "title", "hello", "tag", "bulk");
    }

    /** Items {@code 0 .. numDocs-1}, each a {@link #columnarIndexRequest} with its index as id. */
    private static BulkItemRequest[] columnarItems(int numDocs) {
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, columnarIndexRequest(Integer.toString(i)));
        }
        return items;
    }

    private static SourceBatch buildColumnarBatch(int numDocs) throws IOException {
        List<BytesReference> sources = new ArrayList<>(numDocs);
        for (int i = 0; i < numDocs; i++) {
            sources.add(new BytesArray("{\"title\":\"doc-" + i + "\",\"tag\":\"batch\"}"));
        }
        return EscfEncoder.encode(sources, XContentType.JSON);
    }

    public void testBatchIndexOnPrimaryAbortedItem() throws Exception {
        IndexShard shard = newMappedPrimaryShard();

        BulkItemRequest[] items = new BulkItemRequest[] { new BulkItemRequest(0, indexRequest("1")) };

        items[0].setPrimaryResponse(
            BulkItemResponse.failure(
                0,
                DocWriteRequest.OpType.INDEX,
                new BulkItemResponse.Failure("index", "1", new RuntimeException("aborted"), true)
            )
        );

        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

        try (SourceBatch batch = buildBatch(1)) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();
        }

        assertFalse(context.hasMoreOperationsToExecute());

        closeShards(shard);
    }

    private static final String NESTED_MAPPING = """
        {
          "dynamic": "strict",
          "properties": {
            "host": {
              "properties": {
                "name":   { "type": "keyword" },
                "ip":     { "type": "keyword" }
              }
            },
            "message": { "type": "keyword" }
          }
        }""";

    private static final String ARRAY_MAPPING = """
        {
          "dynamic": "strict",
          "properties": {
            "tags":    { "type": "keyword" },
            "scores":  { "type": "integer" },
            "message": { "type": "keyword" }
          }
        }""";

    private static final String NESTED_ARRAY_MAPPING = """
        {
          "dynamic": "strict",
          "properties": {
            "host": {
              "properties": {
                "name": { "type": "keyword" },
                "tags": { "type": "keyword" }
              }
            },
            "message": { "type": "keyword" }
          }
        }""";

    private static final String RUNTIME_FIELD_MAPPING = """
        {
          "dynamic": "strict",
          "runtime": {
            "title_upper": { "type": "keyword" }
          },
          "properties": {
            "title":   { "type": "keyword" },
            "count":   { "type": "integer" },
            "tag":     { "type": "keyword" }
          }
        }""";

    private IndexShard newPrimaryShardWithMapping(String mapping) throws IOException {
        IndexMetadata metadata = IndexMetadata.builder("index")
            .putMapping(mapping)
            .settings(SYNTHETIC_SOURCE_SETTINGS)
            .primaryTerm(0, 1)
            .build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        trackedShards.add(shard);
        recoverShardFromStore(shard);
        return shard;
    }

    public void testBatchIndexWithArrayFieldsFallsBack() throws Exception {
        // Array-valued columns are outside the v1 batch support matrix (each leaf column is
        // expected to be a scalar). The batch path must return early via fallback rather than
        // throwing, leaving the items for the sequential path to process.
        IndexShard shard = newPrimaryShardWithMapping(ARRAY_MAPPING);

        int numDocs = randomIntBetween(2, 10);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        List<BytesReference> sources = new ArrayList<>();
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, indexRequest(Integer.toString(i)));
            try (XContentBuilder b = XContentBuilder.builder(XContentType.JSON.xContent())) {
                b.startObject();
                b.array("tags", "tag-" + i + "-a", "tag-" + i + "-b");
                b.array("scores", i * 10, i * 20);
                b.field("message", "doc-" + i);
                b.endObject();
                sources.add(BytesReference.bytes(b));
            }
        }

        try (EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON)) {
            BulkShardRequest bulkShardRequest = new BulkShardRequest(
                shard.shardId(),
                SplitShardCountSummary.IRRELEVANT,
                RefreshPolicy.NONE,
                items
            );
            BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();

            // Fallback contract: no per-item responses produced, items remain queued for the
            // caller's sequential path.
            assertTrue(context.hasMoreOperationsToExecute());
        }

        closeShards(shard);
    }

    public void testBatchIndexWithNestedFieldsAndArraysFallsBack() throws Exception {
        // Same as above but nested under an object mapper.
        IndexShard shard = newPrimaryShardWithMapping(NESTED_ARRAY_MAPPING);

        int numDocs = randomIntBetween(2, 10);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        List<BytesReference> sources = new ArrayList<>();
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, indexRequest(Integer.toString(i)));
            try (XContentBuilder b = XContentBuilder.builder(XContentType.JSON.xContent())) {
                b.startObject();
                b.startObject("host");
                b.field("name", "host-" + i);
                b.array("tags", "env-" + i, "prod");
                b.endObject();
                b.field("message", "combined test " + i);
                b.endObject();
                sources.add(BytesReference.bytes(b));
            }
        }

        try (EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON)) {
            BulkShardRequest bulkShardRequest = new BulkShardRequest(
                shard.shardId(),
                SplitShardCountSummary.IRRELEVANT,
                RefreshPolicy.NONE,
                items
            );
            BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();

            assertTrue(context.hasMoreOperationsToExecute());
        }

        closeShards(shard);
    }

    public void testFallbackIndexesRowsThroughSequentialPath() throws Exception {
        IndexShard shard = newPrimaryShardWithMapping(RUNTIME_FIELD_MAPPING);

        int numDocs = 10;
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        List<BytesReference> sources = new ArrayList<>();
        Map<String, Map<String, Object>> expectedById = new HashMap<>();
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, indexRequest(Integer.toString(i)));
            BytesReference source = new BytesArray("{\"title\":\"doc-" + i + "\",\"count\":" + i + ",\"tag\":\"batch\"}");
            sources.add(source);
            expectedById.put(Integer.toString(i), asMap(source));
        }

        try (EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON)) {
            for (int i = 0; i < numDocs; i++) {
                // the shape BulkShardRequest(StreamInput) produces on the receiving node: a row reference and no bytes
                ((IndexRequest) items[i].request()).indexSource().setSourceRow(batch, i, XContentType.JSON);
            }
            BulkShardRequest request = new BulkShardRequest(shard.shardId(), SplitShardCountSummary.IRRELEVANT, RefreshPolicy.NONE, items);
            request.setBulkShardBatch(new BulkShardBatch(batch));
            BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(request, shard);

            PlainActionFuture<Void> future = new PlainActionFuture<>();

            // Columnar indexing does not support runtime fields
            // TODO: Possibly add a test mapper which always returns false for this test.
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();
            assertTrue("a runtime field in the mapping must send the batch to the sequential path", context.hasMoreOperationsToExecute());

            // Mimic production runnable
            while (context.hasMoreOperationsToExecute()) {
                TransportShardBulkAction.executeBulkItemRequest(
                    context,
                    null,
                    threadPool::absoluteTimeInMillis,
                    new TransportShardBulkActionTests.NoopMappingUpdatePerformer(),
                    (listener, mappingVersion) -> {},
                    ActionTestUtils.assertNoFailureListener(v -> {}),
                    DocumentParsingProvider.EMPTY_INSTANCE,
                    threadPool.executor(ThreadPool.Names.WRITE)
                );
            }

            assertNotNull("the batch must stay attached to the request", request.getBulkShardBatch());
            for (BulkItemRequest item : items) {
                assertFalse(item.getPrimaryResponse().toString(), item.getPrimaryResponse().isFailed());
                assertTrue("the sequential path must not inline the row", ((IndexRequest) item.request()).indexSource().hasSourceRow());
            }
            assertDocCount(shard, numDocs);

            // Assert that all items are written by the engine as expected
            Map<String, Map<String, Object>> translogById = new HashMap<>();
            try (Translog.Snapshot snapshot = getTranslog(shard).newSnapshot()) {
                Translog.Operation operation;
                while ((operation = snapshot.next()) != null) {
                    Translog.Index index = (Translog.Index) operation;
                    translogById.put(Uid.decodeId(index.uid()), asMap(index.source()));
                }
            }
            assertThat(translogById, equalTo(expectedById));
        }

        closeShards(shard);
    }

    private static Map<String, Object> asMap(BytesReference source) {
        return XContentHelper.convertToMap(source, false, XContentType.JSON).v2();
    }

    public void testBatchIndexOnPrimarySingleDoc() throws Exception {
        IndexShard shard = newColumnarPrimaryShard();

        BulkItemRequest[] items = { new BulkItemRequest(0, columnarIndexRequest("1")) };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

        try (SourceBatch batch = buildColumnarBatch(1)) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();
        }

        assertFalse(context.hasMoreOperationsToExecute());
        BulkItemResponse response = items[0].getPrimaryResponse();
        assertThat(response, notNullValue());
        assertFalse(response.isFailed());
        assertThat(response.getResponse().getResult(), equalTo(DocWriteResponse.Result.CREATED));
        assertThat(response.getResponse().getSeqNo(), greaterThanOrEqualTo(0L));

        closeShards(shard);
    }

    public void testBatchIndexOnPrimaryMultipleDocs() throws Exception {
        IndexShard shard = newColumnarPrimaryShard();

        int numDocs = randomIntBetween(2, 20);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, columnarIndexRequest(Integer.toString(i)));
        }
        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

        try (SourceBatch batch = buildColumnarBatch(numDocs)) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();
        }

        assertFalse(context.hasMoreOperationsToExecute());
        for (int i = 0; i < numDocs; i++) {
            BulkItemResponse response = items[i].getPrimaryResponse();
            assertThat(response, notNullValue());
            assertFalse(response.isFailed());
            assertThat(response.getResponse().getResult(), equalTo(DocWriteResponse.Result.CREATED));
        }

        shard.refresh("test");
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            assertThat(searcher.getIndexReader().numDocs(), equalTo(numDocs));
        }

        closeShards(shard);
    }

    public void testBatchIndexOnPrimaryChunking() throws Exception {
        IndexShard shard = newColumnarPrimaryShard();

        int numDocs = ShardBatchIndexer.BATCH_CHUNK_SIZE + randomIntBetween(1, 32);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, columnarIndexRequest(Integer.toString(i)));
        }
        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

        try (SourceBatch batch = buildColumnarBatch(numDocs)) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();
        }

        assertFalse(context.hasMoreOperationsToExecute());
        for (int i = 0; i < numDocs; i++) {
            BulkItemResponse response = items[i].getPrimaryResponse();
            assertThat("doc " + i + " should have a response", response, notNullValue());
            assertFalse("doc " + i + " should not have failed", response.isFailed());
        }

        shard.refresh("test");
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            assertThat(searcher.getIndexReader().numDocs(), equalTo(numDocs));
        }

        closeShards(shard);
    }

    public void testBatchIndexOnPrimaryDuplicateUids() throws Exception {
        IndexShard shard = newColumnarPrimaryShard();

        BulkItemRequest[] items = {
            new BulkItemRequest(0, columnarIndexRequest("same-id")),
            new BulkItemRequest(1, columnarIndexRequest("same-id")) };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

        try (SourceBatch batch = buildColumnarBatch(2)) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();
        }

        // Both operations complete: duplicate UIDs are split across sub-batches, so the second
        // overwrites the first rather than triggering a fallback to the sequential path.
        assertFalse(context.hasMoreOperationsToExecute());
        assertFalse(items[0].getPrimaryResponse().isFailed());
        assertFalse(items[1].getPrimaryResponse().isFailed());

        shard.refresh("test");
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            assertThat(searcher.getIndexReader().numDocs(), equalTo(1));
        }

        closeShards(shard);
    }

    public void testBatchIndexOnPrimaryEngineStopsMidBatch() throws Exception {
        final EngineException lookupFailure = new EngineException(new ShardId("index", "_na_", 0), "simulated version lookup failure");
        final AtomicBoolean failNextLookup = new AtomicBoolean();
        IndexShard shard = newColumnarPrimaryShard(config -> new InternalEngine(config) {
            // Fails the Lucene version lookup the engine performs while planning a sub-batch, i.e. before any sequence
            // number has been consumed for it
            @Override
            protected <T> T performActionWithDirectoryReader(
                Engine.SearcherScope scope,
                CheckedFunction<DirectoryReader, T, IOException> action
            ) throws EngineException {
                if (failNextLookup.compareAndSet(true, false)) {
                    throw lookupFailure;
                }
                return super.performActionWithDirectoryReader(scope, action);
            }
        });

        failNextLookup.set(true);
        BulkItemRequest[] items = { new BulkItemRequest(0, columnarIndexRequest("1")), new BulkItemRequest(1, columnarIndexRequest("2")) };
        BulkPrimaryExecutionContext context = batchIndexOnPrimary(shard, items);

        assertFalse(context.hasMoreOperationsToExecute());
        for (BulkItemRequest item : items) {
            BulkItemResponse response = item.getPrimaryResponse();
            assertTrue(response.isFailed());
            assertThat(response.getFailure().getCause(), sameInstance(lookupFailure));
            assertThat(response.getFailure().getSeqNo(), equalTo(SequenceNumbers.UNASSIGNED_SEQ_NO));
        }

        // the shard is still healthy and the failed items did not consume sequence numbers
        BulkItemRequest[] retry = { new BulkItemRequest(0, columnarIndexRequest("1")), new BulkItemRequest(1, columnarIndexRequest("2")) };
        context = batchIndexOnPrimary(shard, retry);
        assertFalse(context.hasMoreOperationsToExecute());
        for (int i = 0; i < retry.length; i++) {
            BulkItemResponse response = retry[i].getPrimaryResponse();
            assertFalse(response.isFailed());
            assertThat(response.getResponse().getResult(), equalTo(DocWriteResponse.Result.CREATED));
            assertThat(response.getResponse().getSeqNo(), equalTo((long) i));
        }

        closeShards(shard);
    }

    public void testBatchIndexOnPrimaryEngineStopFailsRemainingChunks() throws Exception {
        final EngineException lookupFailure = new EngineException(new ShardId("index", "_na_", 0), "simulated version lookup failure");
        final AtomicBoolean failNextLookup = new AtomicBoolean();
        IndexShard shard = newColumnarPrimaryShard(config -> new InternalEngine(config) {
            // Fails the Lucene version lookup the engine performs while planning a sub-batch, i.e. before any sequence
            // number has been consumed for it
            @Override
            protected <T> T performActionWithDirectoryReader(
                Engine.SearcherScope scope,
                CheckedFunction<DirectoryReader, T, IOException> action
            ) throws EngineException {
                if (failNextLookup.compareAndSet(true, false)) {
                    throw lookupFailure;
                }
                return super.performActionWithDirectoryReader(scope, action);
            }
        });

        // more items than one engine chunk: the engine stops the first chunk while planning its first sub-batch, and the
        // stop must cover the later chunks too, although the lookups they would need succeed
        int numDocs = ShardBatchIndexer.BATCH_CHUNK_SIZE + randomIntBetween(1, 32);
        failNextLookup.set(true);
        BulkItemRequest[] items = columnarItems(numDocs);
        BulkPrimaryExecutionContext context = batchIndexOnPrimary(shard, items);

        assertFalse(context.hasMoreOperationsToExecute());
        for (BulkItemRequest item : items) {
            BulkItemResponse response = item.getPrimaryResponse();
            assertTrue("item " + item.id() + " should have failed", response.isFailed());
            assertThat(response.getFailure().getCause(), sameInstance(lookupFailure));
            assertThat(response.getFailure().getSeqNo(), equalTo(SequenceNumbers.UNASSIGNED_SEQ_NO));
        }
        shard.refresh("test");
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            assertThat(searcher.getIndexReader().numDocs(), equalTo(0));
        }

        // the shard is still healthy and no chunk consumed sequence numbers: the retry creates every item from seq# 0
        BulkItemRequest[] retry = columnarItems(numDocs);
        context = batchIndexOnPrimary(shard, retry);
        assertFalse(context.hasMoreOperationsToExecute());
        for (int i = 0; i < retry.length; i++) {
            BulkItemResponse response = retry[i].getPrimaryResponse();
            assertFalse("item " + i + " should not have failed", response.isFailed());
            assertThat(response.getResponse().getResult(), equalTo(DocWriteResponse.Result.CREATED));
            assertThat(response.getResponse().getSeqNo(), equalTo((long) i));
        }

        closeShards(shard);
    }

    private BulkPrimaryExecutionContext batchIndexOnPrimary(IndexShard shard, BulkItemRequest[] items) throws Exception {
        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        try (SourceBatch batch = buildColumnarBatch(items.length)) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();
        }
        return context;
    }

    public void testBatchIndexOnReplicaSingleDoc() throws Exception {
        IndexShard shard = newColumnarPrimaryShard();

        BulkItemRequest[] items = { new BulkItemRequest(0, columnarIndexRequest("1")) };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

        try (SourceBatch batch = buildColumnarBatch(1)) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();
            assertFalse(context.hasMoreOperationsToExecute());

            IndexShard replica = newColumnarReplicaShard();

            ShardBatchIndexer.ReplicaBatchResult result = shardBatchIndexer.performBatchIndexOnReplica(items, batch, replica);
            assertThat(result.processedItems(), equalTo(1));
            assertThat(result.location(), notNullValue());

            closeShards(shard, replica);
        }
    }

    public void testBatchIndexOnReplicaMultipleDocs() throws Exception {
        IndexShard shard = newColumnarPrimaryShard();

        int numDocs = randomIntBetween(2, 20);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, columnarIndexRequest(Integer.toString(i)));
        }
        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

        try (SourceBatch batch = buildColumnarBatch(numDocs)) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();
            assertFalse(context.hasMoreOperationsToExecute());

            IndexShard replica = newColumnarReplicaShard();

            ShardBatchIndexer.ReplicaBatchResult result = shardBatchIndexer.performBatchIndexOnReplica(items, batch, replica);
            assertThat(result.processedItems(), equalTo(numDocs));
            assertThat(result.location(), notNullValue());

            replica.refresh("test");
            try (Engine.Searcher searcher = replica.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                assertThat(searcher.getIndexReader().numDocs(), equalTo(numDocs));
            }

            closeShards(shard, replica);
        }
    }

    public void testBatchIndexOnReplicaFailedPrimaryResponse() throws Exception {
        IndexShard shard = newColumnarPrimaryShard();

        BulkItemRequest[] items = { new BulkItemRequest(0, columnarIndexRequest("1")), new BulkItemRequest(1, columnarIndexRequest("2")) };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

        try (SourceBatch batch = buildColumnarBatch(2)) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();

            // Override the second item's response with a failure.
            items[1].setPrimaryResponse(
                BulkItemResponse.failure(
                    1,
                    DocWriteRequest.OpType.INDEX,
                    new BulkItemResponse.Failure("index", "2", new RuntimeException())
                )
            );

            IndexShard replica = newColumnarReplicaShard();

            ShardBatchIndexer.ReplicaBatchResult result = shardBatchIndexer.performBatchIndexOnReplica(items, batch, replica);
            assertThat(result.processedItems(), equalTo(1));

            closeShards(shard, replica);
        }
    }

    public void testBatchIndexWithNestedFields() throws Exception {
        // Nested keyword-only object fields resolve to leaf paths (host.name, host.ip, message).
        IndexShard shard = newColumnarPrimaryShardWithMapping(NESTED_MAPPING);

        int numDocs = randomIntBetween(2, 10);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        List<BytesReference> sources = new ArrayList<>();
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, new IndexRequest("index").id(Integer.toString(i)));
            try (XContentBuilder b = XContentBuilder.builder(XContentType.JSON.xContent())) {
                b.startObject();
                b.startObject("host");
                b.field("name", "host-" + i);
                b.field("ip", "10.0.0." + i);
                b.endObject();
                b.field("message", "hello from " + i);
                b.endObject();
                sources.add(BytesReference.bytes(b));
            }
        }

        try (EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON)) {
            BulkShardRequest bulkShardRequest = new BulkShardRequest(
                shard.shardId(),
                SplitShardCountSummary.IRRELEVANT,
                RefreshPolicy.NONE,
                items
            );
            BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();

            assertFalse(context.hasMoreOperationsToExecute());
            for (int i = 0; i < numDocs; i++) {
                BulkItemResponse response = items[i].getPrimaryResponse();
                assertThat(response, notNullValue());
                assertFalse("doc " + i + " should not have failed", response.isFailed());
                assertThat(response.getResponse().getResult(), equalTo(DocWriteResponse.Result.CREATED));
            }

            shard.refresh("test");
            try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                assertThat(searcher.getIndexReader().numDocs(), equalTo(numDocs));
            }
        }

        closeShards(shard);
    }

    public void testBatchIndexColumnarNumericFields_noLeak() throws Exception {
        String numericMapping = """
            {
              "dynamic": "strict",
              "properties": {
                "count":  { "type": "integer" },
                "score":  { "type": "double" }
              }
            }""";
        IndexShard shard = newColumnarPrimaryShardWithMapping(numericMapping);

        int numDocs = randomIntBetween(2, 20);
        BulkItemRequest[] items = new BulkItemRequest[numDocs];
        List<BytesReference> sources = new ArrayList<>();
        for (int i = 0; i < numDocs; i++) {
            items[i] = new BulkItemRequest(i, new IndexRequest("index").id(Integer.toString(i)));
            sources.add(new BytesArray("{\"count\":" + i + ",\"score\":" + (i * 1.5) + "}"));
        }

        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

        try (EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON)) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();
        }

        assertFalse(context.hasMoreOperationsToExecute());
        for (int i = 0; i < numDocs; i++) {
            assertFalse("doc " + i + " should not have failed", items[i].getPrimaryResponse().isFailed());
        }
        // MockPageCacheRecycler.ensureAllPagesAreReleased() is called automatically by ESTestCase.after().

        closeShards(shard);
    }

    /**
     * Verifies that the columnar batch path applies {@code position_increment_gap} between array elements
     * identically to the row path. The parity harness only compares column descriptors and never reads
     * postings, so this end-to-end test pins the invariant against future changes in
     * {@code IndexingChain}'s {@code fieldGen/first} logic.
     */
    public void testBatchIndexTextFieldPositionIncrementGap() throws Exception {
        // Columnar text defaults to index_options=docs (no positions); this test asserts positional phrase behavior, so it must
        // keep positions. The default-gap mapping opts back in explicitly, while the zero-gap mapping relies on the
        // position_increment_gap fallback that keeps positions when a gap is configured without an explicit index_options.
        String defaultGapMapping = """
            {
              "dynamic": "strict",
              "properties": {
                "f": { "type": "text", "index_options": "positions" }
              }
            }""";
        String zeroGapMapping = """
            {
              "dynamic": "strict",
              "properties": {
                "f": { "type": "text", "position_increment_gap": 0 }
              }
            }""";

        for (String mapping : new String[] { defaultGapMapping, zeroGapMapping }) {
            boolean isZeroGap = mapping.contains("position_increment_gap");

            IndexShard rowShard = newColumnarPrimaryShardWithMapping(mapping);
            indexDoc(rowShard, "1", "{\"f\":[\"quick brown\",\"fox jumps\"]}", XContentType.JSON, null);
            rowShard.refresh("test");
            IndexShard batchShard = newColumnarPrimaryShardWithMapping(mapping);
            BulkItemRequest[] items = { new BulkItemRequest(0, new IndexRequest("index").id("1")) };
            BulkShardRequest bulkReq = new BulkShardRequest(
                batchShard.shardId(),
                SplitShardCountSummary.IRRELEVANT,
                RefreshPolicy.NONE,
                items
            );
            BulkPrimaryExecutionContext ctx = new BulkPrimaryExecutionContext(bulkReq, batchShard);
            List<BytesReference> sources = List.of(new BytesArray("{\"f\":[\"quick brown\",\"fox jumps\"]}"));
            try (EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON)) {
                PlainActionFuture<Void> future = new PlainActionFuture<>();
                shardBatchIndexer.performBatchIndexOnPrimary(items, batch, ctx, future);
                future.actionGet();
            }
            assertFalse("batch indexing should not fail", items[0].getPrimaryResponse().isFailed());
            batchShard.refresh("test");

            PhraseQuery boundaryPhrase = new PhraseQuery("f", "brown", "fox");

            try (Engine.Searcher rowSearcher = rowShard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                TopDocs rowHits = rowSearcher.search(boundaryPhrase, 10);
                try (Engine.Searcher batchSearcher = batchShard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                    TopDocs batchHits = batchSearcher.search(boundaryPhrase, 10);
                    if (isZeroGap) {
                        assertThat("row path: gap=0 boundary phrase should match", rowHits.totalHits.value(), equalTo(1L));
                        assertThat("batch path: gap=0 boundary phrase should match", batchHits.totalHits.value(), equalTo(1L));
                    } else {
                        assertThat("row path: default gap boundary phrase should not match", rowHits.totalHits.value(), equalTo(0L));
                        assertThat("batch path: default gap boundary phrase should not match", batchHits.totalHits.value(), equalTo(0L));
                    }
                }
            }

            try (Engine.Searcher rowSearcher = rowShard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                try (Engine.Searcher batchSearcher = batchShard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                    for (String term : new String[] { "quick", "fox" }) {
                        int rowPos = firstPosition(rowSearcher, "f", term);
                        int batchPos = firstPosition(batchSearcher, "f", term);
                        assertThat(
                            "term [" + term + "] position must match between row and batch paths (gap=" + (isZeroGap ? "0" : "100") + ")",
                            batchPos,
                            equalTo(rowPos)
                        );
                    }
                }
            }

            closeShards(rowShard, batchShard);
        }
    }

    /** Returns the first token position of {@code term} in {@code field}, or -1 if absent. */
    private static int firstPosition(Engine.Searcher searcher, String field, String term) throws IOException {
        Terms terms = searcher.getIndexReader().leaves().get(0).reader().terms(field);
        if (terms == null) return -1;
        TermsEnum te = terms.iterator();
        if (te.seekExact(new BytesRef(term)) == false) return -1;
        PostingsEnum pe = te.postings(null, PostingsEnum.POSITIONS);
        if (pe.nextDoc() == PostingsEnum.NO_MORE_DOCS) return -1;
        return pe.nextPosition();
    }

    public void testBatchIndexOnReplicaNoopResponse() throws Exception {
        IndexShard shard = newMappedPrimaryShard();

        BulkItemRequest[] items = new BulkItemRequest[] {
            new BulkItemRequest(0, indexRequest("1")),
            new BulkItemRequest(1, indexRequest("2")) };
        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);

        try (SourceBatch batch = buildBatch(2)) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
            future.actionGet();

            // Override the first item to be a NOOP
            UpdateResponse noopResponse = new UpdateResponse(shard.shardId(), "1", 0, 1, 1, DocWriteResponse.Result.NOOP);
            items[0].setPrimaryResponse(BulkItemResponse.success(0, DocWriteRequest.OpType.INDEX, noopResponse));

            IndexShard replica = newMappedReplicaShard();

            ShardBatchIndexer.ReplicaBatchResult result = shardBatchIndexer.performBatchIndexOnReplica(items, batch, replica);
            // A batch is written as a single contiguous IndexOperationBatch.TranslogRecord, so a NOOP ends the batch where it
            // is encountered. With the NOOP at the leading item, nothing is batched and the NOOP plus the remaining
            // items are left to the serial fallback path (which resumes from processedItems).
            assertThat(result.processedItems(), equalTo(0));

            closeShards(shard, replica);
        }
    }

    // ---------------------------------------------------------------------------------------------------------------------------
    // Nested documents: the children and the root of a document are indexed in one block
    // ---------------------------------------------------------------------------------------------------------------------------

    private static final String NESTED_COLUMNAR_MAPPING = """
        {
          "dynamic": "strict",
          "properties": {
            "@timestamp": { "type": "date" },
            "host": { "type": "keyword" },
            "comments": {
              "type": "nested",
              "properties": {
                "author": { "type": "keyword" },
                "votes": { "type": "long" }
              }
            }
          }
        }""";

    private IndexShard newNestedShard(boolean primary, IndexMode mode) throws IOException {
        Settings settings = Settings.builder().put(COLUMNAR_SETTINGS).put(IndexSettings.MODE.getKey(), mode.getName()).build();
        IndexMetadata metadata = IndexMetadata.builder("index")
            .putMapping(NESTED_COLUMNAR_MAPPING)
            .settings(settings)
            .primaryTerm(0, 1)
            .build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), primary, "n1", metadata, null);
        trackedShards.add(shard);
        if (primary) {
            recoverShardFromStore(shard);
        } else {
            recoveryEmptyReplica(shard, true);
        }
        return shard;
    }

    private IndexShard newNestedPrimaryShard(IndexMode mode, EngineFactory engineFactory) throws IOException {
        Settings settings = Settings.builder().put(COLUMNAR_SETTINGS).put(IndexSettings.MODE.getKey(), mode.getName()).build();
        IndexMetadata metadata = IndexMetadata.builder("index")
            .putMapping(NESTED_COLUMNAR_MAPPING)
            .settings(settings)
            .primaryTerm(0, 1)
            .build();
        ShardRouting routing = shardRoutingBuilder(new ShardId(metadata.getIndex(), 0), "n1", true, ShardRoutingState.INITIALIZING)
            .withRecoverySource(RecoverySource.EmptyStoreRecoverySource.INSTANCE)
            .build();
        IndexShard shard = newShard(routing, null, metadata, null, engineFactory);
        trackedShards.add(shard);
        recoverShardFromStore(shard);
        return shard;
    }

    /** A document with {@code children} comments. */
    private static String nestedSource(String host, int children) {
        StringBuilder comments = new StringBuilder();
        for (int c = 0; c < children; c++) {
            comments.append(c == 0 ? "" : ",").append("{\"author\":\"author-").append(c).append("\",\"votes\":").append(c).append("}");
        }
        return "{\"@timestamp\":\"2025-01-01T00:00:00Z\",\"host\":\""
            + host
            + "\""
            + (children > 0 ? ",\"comments\":[" + comments + "]" : "")
            + "}";
    }

    private static BulkItemRequest[] itemsFor(List<String> ids) {
        BulkItemRequest[] items = new BulkItemRequest[ids.size()];
        for (int i = 0; i < items.length; i++) {
            items[i] = new BulkItemRequest(i, new IndexRequest("index").id(ids.get(i)));
        }
        return items;
    }

    private static EscfBatch encode(List<String> sources) throws IOException {
        return EscfEncoder.encode(sources.stream().<BytesReference>map(BytesArray::new).toList(), XContentType.JSON);
    }

    /** Indexes the documents with the batch path on the primary, and asserts that the whole batch was taken by it. */
    private void indexNestedOnPrimary(IndexShard shard, BulkItemRequest[] items, EscfBatch batch) throws Exception {
        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shard.shardId(),
            SplitShardCountSummary.IRRELEVANT,
            RefreshPolicy.NONE,
            items
        );
        BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(bulkShardRequest, shard);
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        shardBatchIndexer.performBatchIndexOnPrimary(items, batch, context, future);
        future.actionGet();
        assertFalse("the batch path must take documents with nested values", context.hasMoreOperationsToExecute());
        for (BulkItemRequest item : items) {
            assertFalse(item.getPrimaryResponse().isFailed());
        }
    }

    /**
     * Reads the live Lucene documents of {@code shard} and asserts that they are blocks of the children, then their root, in which the
     * children and the root have the sequence number of the root, and only the root has a primary term. The live blocks must be exactly
     * {@code expectedChildren}, which maps the sequence number of each live document to its number of children.
     */
    private static void assertBlocks(IndexShard shard, Map<Long, Integer> expectedChildren) throws IOException {
        shard.refresh("test");
        final Map<Long, Integer> liveChildren = new HashMap<>();
        int roots = 0;
        int children = 0;
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            for (LeafReaderContext leaf : searcher.getIndexReader().leaves()) {
                LeafReader reader = leaf.reader();
                Bits liveDocs = reader.getLiveDocs();
                NumericDocValues seqNos = reader.getNumericDocValues("_seq_no");
                NumericDocValues versions = reader.getNumericDocValues("_version");
                NumericDocValues primaryTerms = reader.getNumericDocValues("_primary_term");
                int pendingChildren = 0;
                long pendingSeqNo = -1;
                for (int doc = 0; doc < reader.maxDoc(); doc++) {
                    if (liveDocs != null && liveDocs.get(doc) == false) {
                        continue;
                    }
                    assertTrue("doc " + doc + " has a _seq_no", seqNos.advanceExact(doc));
                    assertTrue("doc " + doc + " has a _version", versions.advanceExact(doc));
                    final long seqNo = seqNos.longValue();
                    final boolean root = primaryTerms.advanceExact(doc);
                    if (root) {
                        assertThat(
                            "the children before a root have its sequence number",
                            pendingChildren == 0 || pendingSeqNo == seqNo,
                            equalTo(true)
                        );
                        assertNull("two live blocks with seqNo [" + seqNo + "]", liveChildren.put(seqNo, pendingChildren));
                        roots++;
                        pendingChildren = 0;
                    } else {
                        pendingSeqNo = pendingChildren == 0 ? seqNo : pendingSeqNo;
                        assertThat("the children of one block share a sequence number", seqNo, equalTo(pendingSeqNo));
                        pendingChildren++;
                        children++;
                    }
                }
                assertThat("a block does not end with children", pendingChildren, equalTo(0));
            }
            assertThat(searcher.getIndexReader().numDocs(), equalTo(roots + children));
        }
        assertThat("the live blocks, by seqNo of the root and number of children", liveChildren, equalTo(expectedChildren));
    }

    /** The expected blocks of documents that got the sequence numbers 0, 1, ... in order. */
    private static Map<Long, Integer> blocksInOrder(int[] children) {
        final Map<Long, Integer> blocks = new HashMap<>();
        for (int seqNo = 0; seqNo < children.length; seqNo++) {
            blocks.put((long) seqNo, children[seqNo]);
        }
        return blocks;
    }

    private static List<String> idsUpTo(int n) {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            ids.add("doc-" + i);
        }
        return ids;
    }

    public void testBatchIndexNestedOnPrimaryWritesBlocks() throws Exception {
        // logsdb_columnar has an index sort, which makes Lucene need the parent field of the blocks
        IndexShard shard = newNestedShard(true, randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR));
        int numDocs = randomIntBetween(2, 12);
        int[] children = new int[numDocs];
        List<String> sources = new ArrayList<>();
        for (int i = 0; i < numDocs; i++) {
            children[i] = randomIntBetween(0, 3);
            sources.add(nestedSource("host-" + i, children[i]));
        }
        children[0] = randomIntBetween(1, 3);
        sources.set(0, nestedSource("host-0", children[0]));

        try (EscfBatch batch = encode(sources)) {
            indexNestedOnPrimary(shard, itemsFor(idsUpTo(numDocs)), batch);
        }
        assertBlocks(shard, blocksInOrder(children));
        closeShards(shard);
    }

    public void testBatchIndexNestedUpdateReplacesTheWholeBlock() throws Exception {
        IndexShard shard = newNestedShard(true, randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR));
        try (EscfBatch batch = encode(List.of(nestedSource("a", 3), nestedSource("b", 2)))) {
            indexNestedOnPrimary(shard, itemsFor(List.of("a", "b")), batch);
        }
        assertBlocks(shard, Map.of(0L, 3, 1L, 2));

        // an update with fewer children, then with none: the children of the old version must not stay behind
        try (EscfBatch batch = encode(List.of(nestedSource("a", 1)))) {
            indexNestedOnPrimary(shard, itemsFor(List.of("a")), batch);
        }
        // the update of a got seqNo 2, so the block of seqNo 0 is gone
        assertBlocks(shard, Map.of(1L, 2, 2L, 1));
        try (EscfBatch batch = encode(List.of(nestedSource("a", 0)))) {
            indexNestedOnPrimary(shard, itemsFor(List.of("a")), batch);
        }
        assertBlocks(shard, Map.of(1L, 2, 3L, 0));
        closeShards(shard);
    }

    public void testBatchIndexNestedThenDeleteLeavesNoChildren() throws Exception {
        IndexShard shard = newNestedShard(true, randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR));
        try (EscfBatch batch = encode(List.of(nestedSource("a", 3), nestedSource("b", 2)))) {
            indexNestedOnPrimary(shard, itemsFor(List.of("a", "b")), batch);
        }
        deleteDoc(shard, "a");
        shard.refresh("test");
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            assertThat("only b and its 2 children are left", searcher.getIndexReader().numDocs(), equalTo(3));
        }
        assertBlocks(shard, Map.of(1L, 2));
        closeShards(shard);
    }

    public void testBatchIndexNestedOnReplica() throws Exception {
        IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        IndexShard primary = newNestedShard(true, mode);
        IndexShard replica = newNestedShard(false, mode);
        int[] children = new int[] { 2, 0, 3 };
        try (EscfBatch batch = encode(List.of(nestedSource("a", 2), nestedSource("b", 0), nestedSource("c", 3)))) {
            BulkItemRequest[] items = itemsFor(List.of("a", "b", "c"));
            indexNestedOnPrimary(primary, items, batch);
            ShardBatchIndexer.ReplicaBatchResult result = shardBatchIndexer.performBatchIndexOnReplica(items, batch, replica);
            assertThat("the replica takes the whole batch", result.processedItems(), equalTo(3));
        }
        assertBlocks(primary, blocksInOrder(children));
        assertBlocks(replica, blocksInOrder(children));
        closeShards(primary, replica);
    }

    public void testBatchIndexedNestedDocumentsAreReplayedFromTheTranslog() throws Exception {
        IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        IndexShard shard = newNestedShard(true, mode);
        int[] children = new int[] { 2, 0, 3 };
        try (EscfBatch batch = encode(List.of(nestedSource("a", 2), nestedSource("b", 0), nestedSource("c", 3)))) {
            indexNestedOnPrimary(shard, itemsFor(List.of("a", "b", "c")), batch);
        }
        assertBlocks(shard, blocksInOrder(children));
        // closed without a flush, so that the new shard replays the translog, which holds the batch as one row for each document
        IndexShard recovered = reinitShard(shard);
        trackedShards.add(recovered);
        recoverShardFromStore(recovered);
        assertBlocks(recovered, blocksInOrder(children));
        closeShards(recovered);
    }

    public void testBatchIndexNestedReservesTheChildrenAgainstTheDocumentLimit() throws Exception {
        // The limit is 6 documents. a, b and c reserve 3, 1 and 4 documents, so c does not fit. If a document only reserved itself,
        // the three would reserve 3 and c would be indexed.
        IndexShard shard = newNestedPrimaryShard(randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR), new MaxDocsEngineFactory(6));
        BulkItemRequest[] items = itemsFor(List.of("a", "b", "c"));
        try (EscfBatch batch = encode(List.of(nestedSource("a", 2), nestedSource("b", 0), nestedSource("c", 3)))) {
            BulkShardRequest bulkShardRequest = new BulkShardRequest(
                shard.shardId(),
                SplitShardCountSummary.IRRELEVANT,
                RefreshPolicy.NONE,
                items
            );
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            shardBatchIndexer.performBatchIndexOnPrimary(items, batch, new BulkPrimaryExecutionContext(bulkShardRequest, shard), future);
            future.actionGet();
        }
        assertFalse(items[0].getPrimaryResponse().isFailed());
        assertFalse(items[1].getPrimaryResponse().isFailed());
        assertTrue(items[2].getPrimaryResponse().isFailed());
        assertThat(
            items[2].getPrimaryResponse().getFailure().getMessage(),
            containsString("Number of documents in the shard cannot exceed [6]")
        );
        assertBlocks(shard, Map.of(0L, 2, 1L, 0));
        closeShards(shard);
    }

    public void testBatchIndexNestedUpdateOnReplicaInOrder() throws Exception {
        assertNestedUpdateOnReplica(true);
    }

    public void testBatchIndexNestedUpdateOnReplicaOutOfOrder() throws Exception {
        assertNestedUpdateOnReplica(false);
    }

    /**
     * An update with fewer children reaches the replica after the document it replaces, which the replica indexes as an update of the
     * whole block, or before it, which the replica indexes as a stale operation. Either way only the block of the update stays live.
     */
    private void assertNestedUpdateOnReplica(boolean inOrder) throws Exception {
        IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        IndexShard primary = newNestedShard(true, mode);
        IndexShard replica = newNestedShard(false, mode);
        BulkItemRequest[] original = itemsFor(List.of("a"));
        BulkItemRequest[] update = itemsFor(List.of("a"));
        try (
            EscfBatch originalBatch = encode(List.of(nestedSource("a", 3)));
            EscfBatch updateBatch = encode(List.of(nestedSource("a", 1)))
        ) {
            indexNestedOnPrimary(primary, original, originalBatch);
            indexNestedOnPrimary(primary, update, updateBatch);
            // the replication action hands the replica the highest seqNo of an update or a delete of the primary
            replica.advanceMaxSeqNoOfUpdatesOrDeletes(primary.getMaxSeqNoOfUpdatesOrDeletes());
            if (inOrder) {
                assertThat(shardBatchIndexer.performBatchIndexOnReplica(original, originalBatch, replica).processedItems(), equalTo(1));
                assertThat(shardBatchIndexer.performBatchIndexOnReplica(update, updateBatch, replica).processedItems(), equalTo(1));
            } else {
                assertThat(shardBatchIndexer.performBatchIndexOnReplica(update, updateBatch, replica).processedItems(), equalTo(1));
                assertThat(shardBatchIndexer.performBatchIndexOnReplica(original, originalBatch, replica).processedItems(), equalTo(1));
            }
        }
        assertBlocks(primary, Map.of(1L, 1));
        assertBlocks(replica, Map.of(1L, 1));
        closeShards(primary, replica);
    }
}
