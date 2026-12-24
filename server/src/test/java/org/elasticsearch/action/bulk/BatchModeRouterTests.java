/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingState;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.MockBytesRefRecycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.sourcebatch.LeafSink;
import org.elasticsearch.sourcebatch.Slicer;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.sourcebatch.SourceRowCursor;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.After;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class BatchModeRouterTests extends ESTestCase {

    private final MockBytesRefRecycler recycler = new MockBytesRefRecycler();
    private final List<SourceBatch> takenBatches = new ArrayList<>();

    /** Releases the batches taken from routers, then checks that no recycler page is still held. */
    @After
    public void releaseTakenBatches() {
        Releasables.close(takenBatches);
        recycler.close();
    }

    /** Takes the router's shard batches and registers them for release after the test. */
    private Map<ShardId, SourceBatch> takeShardBatches(BatchRouterSet router) {
        Map<ShardId, SourceBatch> batches = router.shardBatches();
        takenBatches.addAll(batches.values());
        return batches;
    }

    /** Data stream name used by tests that exercise the single-backing-index TSDB path. */
    private static final String DATA_STREAM = "metrics-app-default";
    /** Fixed epoch for backing index names so tests do not depend on wall-clock time. */
    private static final long EPOCH_MILLIS = 1704067200000L; // 2024-01-01T00:00:00Z

    private static final String GEN_1_START = "2024-01-01T00:00:00Z";
    private static final String GEN_1_END = "2024-06-01T00:00:00Z";

    private static final Instant IN_GEN_1 = Instant.parse("2024-03-01T00:00:00Z");

    /** Builds a plain {@link IndexMetadata} with no routing path (Unpartitioned strategy). */
    private static IndexMetadata plainMetadata(String name, int shards) {
        return IndexMetadata.builder(name).settings(indexSettings(name).put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards)).build();
    }

    /** Like {@link #plainMetadata} but with {@code index.batch_indexing} explicitly set, as x-content batch encoding is per-index. */
    private static IndexMetadata plainMetadata(String name, int shards, boolean batchIndexing) {
        return IndexMetadata.builder(name)
            .settings(
                indexSettings(name).put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards)
                    .put(IndexSettings.BATCH_INDEXING.getKey(), batchIndexing)
            )
            .build();
    }

    /**
     * Builds a TSDB backing index whose routing strategy is
     * {@link IndexRouting.ExtractFromSource.ForIndexDimensions}: time_series mode plus a non-empty
     * {@code index.dimensions}, which is what selects that strategy in
     * {@link IndexRouting#fromIndexMetadata}.
     */
    private static IndexMetadata tsdbBackingIndex(int generation, int shards, String start, String end) {
        String name = DataStream.getDefaultBackingIndexName(DATA_STREAM, generation, EPOCH_MILLIS);
        return IndexMetadata.builder(name)
            .settings(
                indexSettings(name).put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards)
                    .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
                    .put(IndexMetadata.INDEX_DIMENSIONS.getKey(), "dim")
                    .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), start)
                    .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), end)
            )
            .build();
    }

    private static Settings.Builder indexSettings(String indexName) {
        return Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put(IndexMetadata.SETTING_INDEX_UUID, indexName + "-uuid")
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0);
    }

    private static ProjectMetadata project(IndexMetadata... indices) {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(ProjectId.DEFAULT);
        for (IndexMetadata index : indices) {
            builder.put(index, false);
        }
        return builder.build();
    }

    /** A time series data stream over the given backing indices, in generation order. */
    private static ProjectMetadata projectWithDataStream(IndexMetadata... backingIndices) {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(ProjectId.DEFAULT);
        List<Index> indices = new ArrayList<>();
        for (IndexMetadata index : backingIndices) {
            builder.put(index, false);
            indices.add(index.getIndex());
        }
        builder.put(
            DataStream.builder(DATA_STREAM, indices).setGeneration(backingIndices.length).setIndexMode(IndexMode.TIME_SERIES).build()
        );
        return builder.build();
    }

    /** The documents backing a batch, kept so tests can assert the rows survived the scatter unchanged. */
    private record Docs(EscfBatch batch, List<BytesReference> sources) {}

    /** Builds a batch of {@code n} rows, each {@code {"dim": "d<i>", "val": i}}. */
    private Docs buildDocs(int n) throws IOException {
        List<BytesReference> sources = new ArrayList<>(n);
        try (EscfEncoder encoder = new EscfEncoder(recycler)) {
            for (int i = 0; i < n; i++) {
                XContentBuilder doc = JsonXContent.contentBuilder();
                doc.startObject();
                doc.field("dim", "d" + i);
                doc.field("val", (long) i);
                doc.endObject();
                BytesReference source = BytesReference.bytes(doc);
                sources.add(source);
                encoder.parseToScratch(source, XContentType.JSON, LeafSink.NO_OP);
                encoder.commitScratchTo(0);
            }
            return new Docs(encoder.buildPartition(0), sources);
        }
    }

    /** Builds a batch of {@code n} rows, as {@link #buildDocs(int)} does. */
    private EscfBatch buildBatch(int n) throws IOException {
        return buildDocs(n).batch();
    }

    /**
     * Builds sourceless {@link IndexRequest}s referencing rows {@code 0..numDocs-1} of {@code batch}
     * and attaches the batch under {@code batchKey} — the name the requests target, which is what
     * the router keys on.
     */
    private static BulkRequest buildBulkRequest(String batchKey, EscfBatch batch, int numDocs) {
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(rowRequest(batchKey, batch, i));
        }
        bulkRequest.setPreBuiltBatches(Map.of(batchKey, batch));
        return bulkRequest;
    }

    private static IndexRequest rowRequest(String indexName, EscfBatch batch, int row) {
        IndexRequest request = new IndexRequest(indexName).id("doc-" + row).opType(DocWriteRequest.OpType.INDEX);
        request.indexSource().setSourceRow(batch, row, XContentType.JSON);
        return request;
    }

    /** A row-bearing request for a TSDB data stream: create-only, with the timestamp and tsid pre-computed. */
    private static IndexRequest tsdbRowRequest(String indexName, EscfBatch batch, int row, Instant timestamp) {
        IndexRequest request = new IndexRequest(indexName).opType(DocWriteRequest.OpType.CREATE);
        request.indexSource().setSourceRow(batch, row, XContentType.JSON);
        // The source is empty, so both of these must be supplied by the batch producer.
        request.setTimeSeriesTimestamp(timestamp);
        request.tsid(new BytesRef("tsid-" + row));
        return request;
    }

    /**
     * Mirror of {@link BulkOperation}'s shard grouping loop: resolves the concrete write index and
     * routing for each item, then delegates the full routing step — pre-process, routing decision,
     * post-process, and batch bookkeeping — to {@link BatchModeRouter#route}. Calls
     * {@link BatchModeRouter#buildGrouping} after the scan, matching the production path.
     *
     * @param skipRows rows to drop before routing, standing in for items that fail validation in the
     *                 real loop
     */
    private static Map<ShardId, List<BulkItemRequest>> routeAll(
        BatchRouterSet router,
        BulkRequest bulkRequest,
        ProjectMetadata project,
        Set<Integer> skipRows
    ) {
        router.preResolveTimestamps(project, bulkRequest.requests());
        Map<ShardId, List<BulkItemRequest>> requestsByShard = new HashMap<>();
        int slot = 0;
        for (DocWriteRequest<?> docWriteRequest : bulkRequest.requests) {
            if (docWriteRequest == null) {
                // an item that had already failed, which the real loop passes over as well
                slot++;
                continue;
            }
            IndexRequest request = (IndexRequest) docWriteRequest;
            BulkItemRequest item = new BulkItemRequest(slot++, request);
            if (skipRows.contains(request.indexSource().rowIndex())) {
                continue;
            }
            IndexAbstraction abstraction = project.getIndicesLookup().get(request.index());
            Index concreteIndex = request.getConcreteWriteIndex(abstraction, project);
            IndexRouting routing = IndexRouting.fromIndexMetadata(project.getIndexSafe(concreteIndex));
            router.route(item, request, abstraction, concreteIndex, routing, project, requestsByShard);
        }
        return router.buildGrouping(requestsByShard, (item, e) -> { throw new AssertionError("unexpected routing failure", e); });
    }

    private static Map<ShardId, List<BulkItemRequest>> routeAll(BatchRouterSet router, BulkRequest bulkRequest, ProjectMetadata project) {
        return routeAll(router, bulkRequest, project, Set.of());
    }

    /** Asserts every shard's items map 1:1 and in order onto its batch's rows. */
    private static void assertShardsAligned(Map<ShardId, List<BulkItemRequest>> requestsByShard, Map<ShardId, SourceBatch> shardBatches) {
        BatchModeRouter.validateBatchAlignment(requestsByShard, shardBatches);
        for (Map.Entry<ShardId, List<BulkItemRequest>> entry : requestsByShard.entrySet()) {
            SourceBatch shardBatch = shardBatches.get(entry.getKey());
            assertThat("no batch for shard " + entry.getKey(), shardBatch, notNullValue());
            assertThat("row count for shard " + entry.getKey(), shardBatch.docCount(), equalTo(entry.getValue().size()));
            assertTrue("rows not aligned for shard " + entry.getKey(), BulkShardBatch.rowsAlignWithItems(shardBatch, entry.getValue()));
        }
    }

    private static Map<String, Object> asMap(BytesReference source) {
        return XContentHelper.convertToMap(source, false, XContentType.JSON).v2();
    }

    /** A batch for an alias is keyed by the alias, the name the items target, whatever its write index is called. */
    public void testBatchKeyedByAliasRoutesToItsWriteIndex() throws IOException {
        int numDocs = randomIntBetween(3, 20);
        IndexMetadata writeIndex = IndexMetadata.builder(plainMetadata("write-index", 1))
            .putAlias(AliasMetadata.builder("myalias").writeIndex(true))
            .build();
        IndexMetadata otherIndex = IndexMetadata.builder(plainMetadata("other-index", 1))
            .putAlias(AliasMetadata.builder("myalias").writeIndex(false))
            .build();
        ProjectMetadata project = project(writeIndex, otherIndex);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = buildBulkRequest("myalias", batch, numDocs);

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> result = takeShardBatches(router);

        assertThat(result.keySet(), equalTo(Set.of(new ShardId(writeIndex.getIndex(), 0))));
        assertShardsAligned(requestsByShard, result);
        router.close();
    }

    /**
     * A direct write to a backing index of a data stream is a legal bulk item when it is not append-only, as an
     * {@code INDEX} with {@code if_seq_no} and {@code if_primary_term} is. Its batch is keyed by the name of the backing
     * index, the name the items target, and routes to that index like any other.
     */
    public void testBatchKeyedByBackingIndexRoutesToIt() throws IOException {
        IndexMetadata backing = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        ProjectMetadata project = projectWithDataStream(backing);
        String backingName = backing.getIndex().getName();
        IndexAbstraction backingAbstraction = project.getIndicesLookup().get(backingName);
        int numDocs = randomIntBetween(2, 10);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = new BulkRequest();
        for (int row = 0; row < numDocs; row++) {
            IndexRequest request = tsdbRowRequest(backingName, batch, row, IN_GEN_1).opType(DocWriteRequest.OpType.INDEX)
                .setIfSeqNo(0)
                .setIfPrimaryTerm(1);
            // The bulk action itself must accept the request, which it does not for a create into a backing index.
            TransportBulkAction.prohibitAppendWritesInBackingIndices(request, backingAbstraction, project::index, Settings.EMPTY);
            bulkRequest.add(request);
        }
        bulkRequest.setPreBuiltBatches(Map.of(backingName, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> result = takeShardBatches(router);

        assertThat(result.keySet(), equalTo(Set.of(new ShardId(backing.getIndex(), 0))));
        assertThat(result.values().iterator().next().docCount(), equalTo(numDocs));
        assertShardsAligned(requestsByShard, result);
        router.close();
    }

    /**
     * An item that its router rejects does not write to the index, so it must not stop a later item of another batch
     * from writing to it.
     */
    public void testRejectedItemDoesNotClaimItsIndex() throws IOException {
        IndexMetadata index = IndexMetadata.builder(plainMetadata("myindex", 1))
            .putAlias(AliasMetadata.builder("myalias").writeIndex(true))
            .build();
        ProjectMetadata project = project(index);
        EscfBatch aliasBatch = buildBatch(1);
        EscfBatch indexBatch = buildBatch(1);
        // The row of the alias item is not in its batch, so its router rejects it.
        IndexRequest outOfRange = rowRequest("myalias", aliasBatch, 5);
        IndexRequest valid = rowRequest("myindex", indexBatch, 0);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(outOfRange);
        bulkRequest.add(valid);
        bulkRequest.setPreBuiltBatches(Map.of("myalias", aliasBatch, "myindex", indexBatch));
        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        try {
            IndexAbstraction aliasAbstraction = project.getIndicesLookup().get("myalias");
            expectThrows(
                IllegalArgumentException.class,
                () -> router.route(
                    new BulkItemRequest(0, outOfRange),
                    outOfRange,
                    aliasAbstraction,
                    index.getIndex(),
                    IndexRouting.fromIndexMetadata(index),
                    project,
                    new HashMap<>()
                )
            );

            // Nothing was routed to the index through the alias, so an item of the other batch can write to it.
            router.route(
                new BulkItemRequest(1, valid),
                valid,
                project.getIndicesLookup().get("myindex"),
                index.getIndex(),
                IndexRouting.fromIndexMetadata(index),
                project,
                new HashMap<>()
            );
        } finally {
            router.close();
        }
    }

    /** An alias and the index it points to write to the same index, so a bulk cannot carry a batch for each. */
    public void testBatchesForAliasAndItsWriteIndexAreRejected() throws IOException {
        IndexMetadata index = IndexMetadata.builder(plainMetadata("myindex", 1))
            .putAlias(AliasMetadata.builder("myalias").writeIndex(true))
            .build();
        ProjectMetadata project = project(index);
        EscfBatch aliasBatch = buildBatch(1);
        EscfBatch indexBatch = buildBatch(1);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(rowRequest("myalias", aliasBatch, 0));
        bulkRequest.add(rowRequest("myindex", indexBatch, 0));
        bulkRequest.setPreBuiltBatches(Map.of("myalias", aliasBatch, "myindex", indexBatch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        try {
            var e = expectThrows(IllegalArgumentException.class, () -> routeAll(router, bulkRequest, project));
            assertThat(e.getMessage(), containsString("a bulk must carry a single batch for each index it writes to"));
        } finally {
            router.close();
        }
    }

    /** An item whose row is in the batch of another index would be indexed with the wrong document, so it is rejected. */
    public void testItemWithRowOfAnotherBatchIsRejected() throws IOException {
        EscfBatch batchA = buildBatch(1);
        EscfBatch batchB = buildBatch(1);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(rowRequest("index-a", batchA, 0));
        bulkRequest.add(rowRequest("index-a", batchB, 0)); // names index-a, but its row is in the batch of index-b
        bulkRequest.setPreBuiltBatches(Map.of("index-a", batchA, "index-b", batchB));
        ProjectMetadata project = project(plainMetadata("index-a", 1), plainMetadata("index-b", 1));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        try {
            var e = expectThrows(IllegalArgumentException.class, () -> routeAll(router, bulkRequest, project));
            assertThat(e.getMessage(), containsString("holds a row of a batch other than the pre-built batch supplied for [index-a]"));
        } finally {
            router.close();
        }
    }

    /** One batch under two keys would be owned, and released, by two routers, so it is rejected, and released once. */
    public void testSameBatchUnderTwoKeysIsRejected() throws IOException {
        EscfBatch batch = buildBatch(2);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(rowRequest("index-a", batch, 0));
        bulkRequest.add(rowRequest("index-b", batch, 1));
        bulkRequest.setPreBuiltBatches(Map.of("index-a", batch, "index-b", batch));

        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
        assertThat(e.getMessage(), containsString("the same pre-built batch was supplied for both"));
        assertFalse(bulkRequest.hasPreBuiltBatches());
        // The batch must have been released, once: the check after the test fails if a page is still held, and a
        // second release of the batch trips its own assertion.
    }

    /**
     * A row is the document of one item, so two items on the same row of a batch are a mistake of the producer. It is
     * rejected when the router set is created, with the batch released, and not found out later when items are routed.
     */
    public void testTwoItemsOnTheSameRowAreRejected() throws IOException {
        EscfBatch batch = buildBatch(3);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(rowRequest("myindex", batch, 1));
        bulkRequest.add(rowRequest("myindex", batch, 1));
        bulkRequest.setPreBuiltBatches(Map.of("myindex", batch));

        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
        assertThat(e.getMessage(), containsString("two items hold row 1 of the pre-built batch for [myindex]"));
        assertFalse(bulkRequest.hasPreBuiltBatches());
    }

    /**
     * An item with a row of a batch that was not supplied could take the place of a legitimate item in the timestamp
     * step, when the row numbers are the same, so it is rejected when the router set is created.
     */
    public void testItemWithRowOfBatchNotSuppliedIsRejected() throws IOException {
        EscfBatch supplied = buildBatch(2);
        EscfBatch notSupplied = buildBatch(2);
        try {
            BulkRequest bulkRequest = new BulkRequest();
            bulkRequest.add(rowRequest("myindex", supplied, 1));
            bulkRequest.add(rowRequest("myindex", notSupplied, 1));
            bulkRequest.setPreBuiltBatches(Map.of("myindex", supplied));

            var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
            assertThat(e.getMessage(), containsString("holds a row of a batch that was not supplied for the bulk"));
            assertFalse(bulkRequest.hasPreBuiltBatches());
        } finally {
            // The set never owned this batch, so it is not released with the others.
            notSupplied.close();
        }
    }

    /** Rows of different batches overlap, and must not be taken for the same row. */
    public void testItemsOnTheSameRowOfDifferentBatchesAreAccepted() throws IOException {
        EscfBatch batchA = buildBatch(2);
        EscfBatch batchB = buildBatch(2);
        BulkRequest bulkRequest = new BulkRequest();
        for (int row = 0; row < 2; row++) {
            bulkRequest.add(rowRequest("index-a", batchA, row));
            bulkRequest.add(rowRequest("index-b", batchB, row));
        }
        bulkRequest.setPreBuiltBatches(Map.of("index-a", batchA, "index-b", batchB));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        assertThat(router, notNullValue());
        router.close();
    }

    public void testCreateReturnsNullWhenNoBatches() {
        assertThat(BatchRouterSet.create(new BulkRequest(), true, recycler), nullValue());
    }

    /**
     * A bulk with pre-built batches is rejected when {@code batchIndexingSupported} is false, which {@link BulkOperation} passes for it
     * only when a node of the cluster is too old to receive a batch. The bulk keeps the batches, for its caller to release.
     */
    public void testCreateRejectsPreBuiltBatchesWhenNotSupported() throws IOException {
        int numDocs = randomIntBetween(1, 20);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = buildBulkRequest("myindex", batch, numDocs);
        try {
            var e = expectThrows(IllegalStateException.class, () -> BatchRouterSet.create(bulkRequest, false, recycler));
            assertThat(e.getMessage(), containsString("too old to receive them"));
            assertTrue("the bulk still holds the batch", bulkRequest.hasPreBuiltBatches());
        } finally {
            bulkRequest.releasePreBuiltBatches();
        }
    }

    /** Items that are not yet batches are left as they are when batch indexing is not supported. */
    public void testCreateReturnsNullForXContentItemsWhenNotSupported() {
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest("myindex").id("1").source("{\"field\":1}", XContentType.JSON));
        assertThat(BatchRouterSet.create(bulkRequest, false, recycler), nullValue());
    }

    public void testCreateReturnsNullWhenEmptyBatchMap() {
        BulkRequest request = new BulkRequest();
        request.setPreBuiltBatches(Map.of());
        assertThat(BatchRouterSet.create(request, true, recycler), nullValue());
    }

    /**
     * A {@link SourceBatch} that is not an {@link EscfBatch} is unreachable through any production
     * code path today, so a stub is the only way to exercise the guard. It throws from every method
     * to make it obvious if anything other than the {@code instanceof} check ever touches it.
     */
    private static class NotAnEscfBatch implements SourceBatch {
        @Override
        public int docCount() {
            throw new UnsupportedOperationException();
        }

        @Override
        public SourceSchema schema() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int columnCount() {
            throw new UnsupportedOperationException();
        }

        @Override
        public BytesReference data() {
            throw new UnsupportedOperationException();
        }

        @Override
        public SourceRowCursor rowCursor() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Slicer<SourceBatch> slicer() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long ramBytesUsed() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int estimatedBytes() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
    }

    public void testCreateThrowsForNonEscfBatch() {
        BulkRequest request = new BulkRequest();
        request.setPreBuiltBatches(Map.of("myindex", new NotAnEscfBatch()));
        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(request, true, recycler));
        assertThat(e.getMessage(), containsString("must be an EscfBatch"));
    }

    /**
     * A bulk may carry one batch per index. Items of the two indices are interleaved and the batches have
     * overlapping row indices, so each item must be routed with the batch of its own index.
     */
    public void testMultipleBatchesRouteToTheirOwnIndices() throws IOException {
        int docsA = randomIntBetween(3, 20);
        int docsB = randomIntBetween(3, 20);
        EscfBatch batchA = buildBatch(docsA);
        EscfBatch batchB = buildBatch(docsB);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < Math.max(docsA, docsB); i++) {
            if (i < docsA) {
                bulkRequest.add(rowRequest("index-a", batchA, i));
            }
            if (i < docsB) {
                bulkRequest.add(rowRequest("index-b", batchB, i));
            }
        }
        bulkRequest.setPreBuiltBatches(Map.of("index-a", batchA, "index-b", batchB));
        IndexMetadata mdA = plainMetadata("index-a", randomIntBetween(1, 3));
        IndexMetadata mdB = plainMetadata("index-b", randomIntBetween(1, 3));
        ProjectMetadata project = project(mdA, mdB);

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        assertThat(router, notNullValue());
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> result = takeShardBatches(router);

        assertShardsAligned(requestsByShard, result);
        assertThat(rowsOfIndex(result, mdA.getIndex()), equalTo(docsA));
        assertThat(rowsOfIndex(result, mdB.getIndex()), equalTo(docsB));
        router.close();
    }

    private static int rowsOfIndex(Map<ShardId, SourceBatch> shardBatches, Index index) {
        return shardBatches.entrySet()
            .stream()
            .filter(e -> e.getKey().getIndex().equals(index))
            .mapToInt(e -> e.getValue().docCount())
            .sum();
    }

    /** With several batches, an item whose index has no batch of its own is rejected, not routed with another index's batch. */
    public void testItemWithoutBatchOfItsIndexIsRejectedWithMultipleBatches() throws IOException {
        EscfBatch batchA = buildBatch(1);
        EscfBatch batchB = buildBatch(1);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(rowRequest("index-a", batchA, 0));
        bulkRequest.add(rowRequest("index-c", batchB, 0));
        bulkRequest.setPreBuiltBatches(Map.of("index-a", batchA, "index-b", batchB));
        ProjectMetadata project = project(plainMetadata("index-a", 1), plainMetadata("index-b", 1), plainMetadata("index-c", 1));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        try {
            var e = expectThrows(IllegalArgumentException.class, () -> routeAll(router, bulkRequest, project));
            assertThat(e.getMessage(), containsString("no pre-built batch was supplied for [index-c]"));
        } finally {
            router.close();
        }
    }

    public void testSingleShardAllRowsRouted() throws IOException {
        int numDocs = randomIntBetween(3, 20);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = buildBulkRequest("myindex", batch, numDocs);
        IndexMetadata md = plainMetadata("myindex", 1);
        ProjectMetadata project = project(md);

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        assertThat(router, notNullValue());
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> result = takeShardBatches(router);

        assertThat(result.size(), equalTo(1));
        SourceBatch shardBatch = result.get(new ShardId(md.getIndex(), 0));
        assertThat(shardBatch, notNullValue());
        assertThat(shardBatch.docCount(), equalTo(numDocs));
        assertShardsAligned(requestsByShard, result);
        router.close();
    }

    public void testMultiShardRowsAlignWithItems() throws IOException {
        int numDocs = randomIntBetween(10, 50);
        int numShards = randomIntBetween(2, 5);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = buildBulkRequest("myindex", batch, numDocs);
        IndexMetadata md = plainMetadata("myindex", numShards);
        ProjectMetadata project = project(md);

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> result = takeShardBatches(router);

        assertShardsAligned(requestsByShard, result);
        assertThat(result.size(), equalTo(requestsByShard.size()));
        router.close();
    }

    /**
     * When some (but not all) rows are dropped before routing, the dropped rows flow to the discard
     * partition at scatter time. The remaining non-dropped rows are routed normally and must align
     * with the items that were actually routed.
     */
    public void testSomeRowsDroppedGoesToDiscardPartition() throws IOException {
        int numDocs = randomIntBetween(3, 20);
        int numShards = randomIntBetween(1, 4);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = buildBulkRequest("myindex", batch, numDocs);
        ProjectMetadata project = project(plainMetadata("myindex", numShards));

        // Drop between 1 and numDocs-1 rows so that routedCount > 0 and < docCount.
        int dropCount = randomIntBetween(1, numDocs - 1);
        Set<Integer> dropped = new HashSet<>();
        while (dropped.size() < dropCount) {
            dropped.add(randomIntBetween(0, numDocs - 1));
        }
        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        // No exception — dropped rows go to the discard partition.
        var requestsByShard = routeAll(router, bulkRequest, project, dropped);
        assertFalse("at least one non-dropped row must land on a shard", requestsByShard.isEmpty());
        var shardBatches = takeShardBatches(router);
        assertShardsAligned(requestsByShard, shardBatches);
        router.close();
    }

    public void testAllRowsDroppedProducesNoBatches() throws IOException {
        EscfBatch batch = buildBatch(5);
        BulkRequest bulkRequest = buildBulkRequest("myindex", batch, 5);
        ProjectMetadata project = project(plainMetadata("myindex", 2));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project, Set.of(0, 1, 2, 3, 4));
        assertTrue(requestsByShard.isEmpty());
        assertTrue(takeShardBatches(router).isEmpty());
        router.close();
    }

    /**
     * The first {@code shardBatches()} call scatters the batch and re-points every item at a
     * shard-local row, with the batches attached to in-flight shard requests. A second call would
     * re-scatter, so it must fail loudly. The failure-store redirect pass is not supposed to call it
     * (see {@code BulkOperationTests}).
     */
    public void testSecondShardBatchesCallFails() throws IOException {
        int numDocs = 12;
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = buildBulkRequest("myindex", batch, numDocs);
        ProjectMetadata project = project(plainMetadata("myindex", 3));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> first = takeShardBatches(router);
        assertFalse(first.isEmpty());

        List<Integer> rowsAfterFirst = bulkRequest.requests.stream().map(r -> ((IndexRequest) r).indexSource().rowIndex()).toList();
        var e = expectThrows(IllegalStateException.class, router::shardBatches);
        assertThat(e.getMessage(), containsString("already built"));
        List<Integer> rowsAfterSecond = bulkRequest.requests.stream().map(r -> ((IndexRequest) r).indexSource().rowIndex()).toList();
        assertThat(rowsAfterSecond, equalTo(rowsAfterFirst));
        assertShardsAligned(requestsByShard, first);
        router.close();
    }

    /**
     * In inline-encoder mode the first {@code shardBatches()} call builds each partition and hands its
     * buffers to the returned batch, so a second call cannot succeed. It must fail loudly rather than
     * return nothing: the failure-store redirect pass is not supposed to ask for batches at all (see
     * {@code BulkOperationTests}), and a silent empty result would hide a caller that does.
     */
    public void testSecondShardBatchesCallFailsForInlineEncoders() {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        int numDocs = randomIntBetween(3, 20);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(new IndexRequest("myindex").source("{\"dim\":\"d" + i + "\",\"val\":" + i + "}", XContentType.JSON));
        }
        ProjectMetadata project = project(plainMetadata("myindex", randomIntBetween(1, 3), true));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        assertThat(router, notNullValue());
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> first = takeShardBatches(router);
        assertFalse(first.isEmpty());
        assertThat(first.values().stream().mapToInt(SourceBatch::docCount).sum(), equalTo(numDocs));
        for (DocWriteRequest<?> request : bulkRequest.requests) {
            assertTrue(((IndexRequest) request).indexSource().hasSourceRow());
        }
        assertShardsAligned(requestsByShard, first);

        var e = expectThrows(IllegalStateException.class, router::shardBatches);
        assertThat(e.getMessage(), containsString("already finalized"));
        router.close();
    }

    /**
     * With x-content batch encoding only indices that enable {@code index.batch_indexing} are encoded; items of a disabled index in
     * the same bulk keep their inline source and no batch is created for their shards.
     */
    public void testInlineEncodersOnlyBatchEnabledIndices() {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        ProjectMetadata project = project(plainMetadata("enabled", 2, true), plainMetadata("disabled", 2, false));
        int numDocs = randomIntBetween(4, 20);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            String index = i % 2 == 0 ? "enabled" : "disabled";
            bulkRequest.add(new IndexRequest(index).source("{\"dim\":\"d" + i + "\",\"val\":" + i + "}", XContentType.JSON));
        }

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        assertThat(router, notNullValue());
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> batches = takeShardBatches(router);

        assertFalse(batches.isEmpty());
        assertTrue(batches.keySet().stream().allMatch(shardId -> shardId.getIndexName().equals("enabled")));
        assertThat(batches.values().stream().mapToInt(SourceBatch::docCount).sum(), equalTo((numDocs + 1) / 2));
        for (DocWriteRequest<?> request : bulkRequest.requests) {
            IndexRequest indexRequest = (IndexRequest) request;
            assertThat(indexRequest.index(), indexRequest.indexSource().hasSourceRow(), equalTo(indexRequest.index().equals("enabled")));
        }
        BatchModeRouter.validateBatchAlignment(requestsByShard, batches);
        router.close();
    }

    public void testInlineEncodersRouteAnIndexBeingSplitByTheStateOfItsTarget() throws IOException {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        IndexMetadata unsplit = plainMetadata("splitting", 1, true);
        ShardId sourceShard = new ShardId(unsplit.getIndex(), 0);
        ShardId targetShard = new ShardId(unsplit.getIndex(), 1);
        IndexReshardingState.Split.TargetShardState targetState = randomFrom(
            IndexReshardingState.Split.TargetShardState.CLONE,
            IndexReshardingState.Split.TargetShardState.HANDOFF,
            IndexReshardingState.Split.TargetShardState.SPLIT
        );
        IndexReshardingMetadata resharding = IndexReshardingMetadata.newSplitByMultiple(1, 2);
        if (targetState != IndexReshardingState.Split.TargetShardState.CLONE) {
            resharding = resharding.transitionSplitTargetToNewState(targetShard, IndexReshardingState.Split.TargetShardState.HANDOFF);
        }
        if (targetState == IndexReshardingState.Split.TargetShardState.SPLIT) {
            resharding = resharding.transitionSplitTargetToNewState(targetShard, IndexReshardingState.Split.TargetShardState.SPLIT);
        }
        IndexMetadata splitting = IndexMetadata.builder(unsplit)
            .reshardingMetadata(resharding)
            .reshardAddShards(2)
            .setRoutingNumShards(2)
            .build();

        // The shard that each document is for once the target shard has the handoff, as an index of two shards routes it
        IndexRouting routingOfTwoShards = IndexRouting.fromIndexMetadata(plainMetadata("splitting", 2));
        Map<String, Integer> shardForId = new HashMap<>();
        List<String> ids = new ArrayList<>();
        for (int shard = 0; shard < 2; shard++) {
            for (int i = randomIntBetween(3, 15); i > 0; i--) {
                String id;
                do {
                    id = randomAlphaOfLength(10);
                } while (shardForId.containsKey(id) || routingOfTwoShards.indexShard(new IndexRequest().id(id)) != shard);
                shardForId.put(id, shard);
                ids.add(id);
            }
        }
        Collections.shuffle(ids, random());
        BulkRequest bulkRequest = new BulkRequest();
        for (String id : ids) {
            bulkRequest.add(new IndexRequest("splitting").id(id).source("{\"id\":\"" + id + "\"}", XContentType.JSON));
        }

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        assertThat(router, notNullValue());
        var requestsByShard = routeAll(router, bulkRequest, project(splitting));
        Map<ShardId, SourceBatch> batches = takeShardBatches(router);

        Set<ShardId> shardsWithItems = targetState == IndexReshardingState.Split.TargetShardState.CLONE
            ? Set.of(sourceShard)
            : Set.of(sourceShard, targetShard);
        assertThat(requestsByShard.keySet(), equalTo(shardsWithItems));
        assertThat(batches.keySet(), equalTo(shardsWithItems));
        assertShardsAligned(requestsByShard, batches);
        for (Map.Entry<ShardId, List<BulkItemRequest>> entry : requestsByShard.entrySet()) {
            for (BulkItemRequest item : entry.getValue()) {
                IndexRequest indexRequest = (IndexRequest) item.request();
                int expectedShard = targetState == IndexReshardingState.Split.TargetShardState.CLONE
                    ? 0
                    : shardForId.get(indexRequest.id());
                assertThat(
                    "shard of " + indexRequest.id() + " with the target in " + targetState,
                    entry.getKey().id(),
                    equalTo(expectedShard)
                );
                // The row of the item is the document of the item, not that of another item that its shard's batch has
                indexRequest.indexSource().ensureInlineSource();
                assertThat(asMap(indexRequest.source()), equalTo(Map.of("id", indexRequest.id())));
            }
        }
        router.close();
    }

    public void testInlineEncodersAllIndicesDisabledProducesNoBatches() {
        ProjectMetadata project = project(plainMetadata("disabled", 2, false));
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < 5; i++) {
            bulkRequest.add(new IndexRequest("disabled").source("{\"val\":" + i + "}", XContentType.JSON));
        }

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        assertThat(router, notNullValue());
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> batches = takeShardBatches(router);

        assertTrue(batches.isEmpty());
        BatchModeRouter.validateBatchAlignment(requestsByShard, batches);
        router.close();
    }

    public void testRejectsItemWithoutSourceRow() throws IOException {
        // Item has inline source — no source-row reference.
        IndexRequest request = new IndexRequest("myindex").id("doc-0").source(new HashMap<>());
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(request);
        bulkRequest.setPreBuiltBatches(Map.of("myindex", buildBatch(1)));
        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
        assertThat(e.getMessage(), containsString("must carry a source-row reference"));
        assertFalse(bulkRequest.hasPreBuiltBatches());
    }

    /**
     * Rows that no item holds are indistinguishable, once the bulk is routed, from the rows of the items that were dropped, so
     * a producer that submits fewer items than the rows it attached would see them discarded without any item failing. The
     * bulk is rejected instead, while all of its items are still there.
     */
    public void testRejectsRowsWithNoItem() throws IOException {
        int numDocs = randomIntBetween(2, 20);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = new BulkRequest();
        // Every row but one has an item.
        int rowWithoutItem = randomIntBetween(0, numDocs - 1);
        for (int row = 0; row < numDocs; row++) {
            if (row != rowWithoutItem) {
                bulkRequest.add(rowRequest("myindex", batch, row));
            }
        }
        bulkRequest.setPreBuiltBatches(Map.of("myindex", batch));
        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
        assertThat(e.getMessage(), containsString("items hold only " + (numDocs - 1) + " of them"));
        assertThat(e.getMessage(), containsString("the first without one is row " + rowWithoutItem));
        assertFalse("the bulk no longer holds the batch", bulkRequest.hasPreBuiltBatches());
    }

    /**
     * An item whose index could not be created or rolled over has failed and been taken out of the bulk by the time it is
     * routed, which leaves its slot empty and its row without an item. Such a bulk is routed for the items that are left.
     */
    public void testAcceptsRowsOfItemsThatAlreadyFailed() throws IOException {
        int numDocs = randomIntBetween(2, 20);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = new BulkRequest();
        for (int row = 0; row < numDocs; row++) {
            bulkRequest.add(rowRequest("myindex", batch, row));
        }
        int failed = randomIntBetween(0, numDocs - 1);
        bulkRequest.requests().set(failed, null);
        bulkRequest.setPreBuiltBatches(Map.of("myindex", batch));
        BatchRouterSet.create(bulkRequest, true, recycler).close();
    }

    /** One item that already failed accounts for one row without an item, and not for a second that the producer left out. */
    public void testRejectsMoreRowsWithNoItemThanItemsThatAlreadyFailed() throws IOException {
        int numDocs = randomIntBetween(3, 20);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = new BulkRequest();
        for (int row = 1; row < numDocs; row++) {
            bulkRequest.add(rowRequest("myindex", batch, row));
        }
        bulkRequest.requests().set(0, null);
        bulkRequest.setPreBuiltBatches(Map.of("myindex", batch));
        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
        assertThat(e.getMessage(), containsString("have 2 rows that no item holds, but only 1 of its items failed"));
        assertFalse("the bulk no longer holds the batch", bulkRequest.hasPreBuiltBatches());
    }

    /**
     * An index that cannot be created fails every item that targets it, so the usual shape is a bulk with a batch that no item
     * is left for, next to batches that are whole. The items of the others are routed, and no row of that batch is.
     */
    public void testRoutesTheOtherBatchesWhenEveryItemOfABatchAlreadyFailed() throws IOException {
        int numDocs = randomIntBetween(2, 20);
        EscfBatch failedBatch = buildBatch(numDocs);
        EscfBatch otherBatch = buildBatch(numDocs);
        BulkRequest bulkRequest = new BulkRequest();
        for (int row = 0; row < numDocs; row++) {
            bulkRequest.add(rowRequest("index-a", failedBatch, row));
            bulkRequest.add(rowRequest("index-b", otherBatch, row));
        }
        for (int slot = 0; slot < bulkRequest.requests().size(); slot += 2) {
            bulkRequest.requests().set(slot, null);
        }
        bulkRequest.setPreBuiltBatches(Map.of("index-a", failedBatch, "index-b", otherBatch));
        int numShards = randomIntBetween(1, 3);
        ProjectMetadata project = project(plainMetadata("index-a", numShards), plainMetadata("index-b", numShards));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        try {
            var requestsByShard = routeAll(router, bulkRequest, project);
            Map<ShardId, SourceBatch> batches = takeShardBatches(router);
            assertShardsAligned(requestsByShard, batches);
            int routed = 0;
            for (Map.Entry<ShardId, List<BulkItemRequest>> entry : requestsByShard.entrySet()) {
                assertThat(entry.getKey().getIndexName(), equalTo("index-b"));
                routed += entry.getValue().size();
            }
            assertThat(routed, equalTo(numDocs));
        } finally {
            router.close();
        }
    }

    /**
     * When items have already failed, the rows without an item are counted over all the batches, as the batch of a failed item
     * is not known. So the bulk is rejected for the count, without blaming the batch whose items failed.
     */
    public void testRejectsGapNextToABatchWhoseItemsAlreadyFailed() throws IOException {
        int numDocs = randomIntBetween(2, 20);
        EscfBatch failedBatch = buildBatch(numDocs);
        EscfBatch gapBatch = buildBatch(numDocs);
        BulkRequest bulkRequest = new BulkRequest();
        for (int row = 0; row < numDocs; row++) {
            bulkRequest.add(rowRequest("failedindex", failedBatch, row));
        }
        // the producer left the first row of this batch without an item
        for (int row = 1; row < numDocs; row++) {
            bulkRequest.add(rowRequest("gapindex", gapBatch, row));
        }
        for (int slot = 0; slot < numDocs; slot++) {
            bulkRequest.requests().set(slot, null);
        }
        bulkRequest.setPreBuiltBatches(Map.of("failedindex", failedBatch, "gapindex", gapBatch));

        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
        assertThat(
            e.getMessage(),
            containsString("have " + (numDocs + 1) + " rows that no item holds, but only " + numDocs + " of its items failed")
        );
        assertThat(e.getMessage(), not(containsString("failedindex")));
    }

    /**
     * An item that holds a row out of the range of its batch is rejected when it is routed, and its batch is not also checked
     * for rows without an item. That must not hold for the other batches of the bulk.
     */
    public void testRowOutOfRangeDoesNotExemptOtherBatchesFromTheCoverageCheck() throws IOException {
        int numDocs = randomIntBetween(2, 20);
        EscfBatch gapBatch = buildBatch(numDocs);
        EscfBatch otherBatch = buildBatch(numDocs);
        BulkRequest bulkRequest = new BulkRequest();
        // The items of this batch leave a row without an item...
        int rowWithoutItem = randomIntBetween(0, numDocs - 1);
        for (int row = 0; row < numDocs; row++) {
            if (row != rowWithoutItem) {
                bulkRequest.add(rowRequest("gapindex", gapBatch, row));
            }
        }
        // ...while one of the other batch is out of its range, and the rest of its items cover its rows.
        bulkRequest.add(rowRequest("otherindex", otherBatch, numDocs + randomIntBetween(0, 5)));
        bulkRequest.setPreBuiltBatches(Map.of("gapindex", gapBatch, "otherindex", otherBatch));

        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
        assertThat(e.getMessage(), containsString("[gapindex]"));
    }

    /** A batch that no item holds a row of is a batch whose rows are all without an item, whatever the other batches are. */
    public void testRejectsBatchNoItemHoldsARowOf() throws IOException {
        int numDocs = randomIntBetween(1, 20);
        EscfBatch held = buildBatch(numDocs);
        EscfBatch unheld = buildBatch(numDocs);
        BulkRequest bulkRequest = new BulkRequest();
        for (int row = 0; row < numDocs; row++) {
            bulkRequest.add(rowRequest("heldindex", held, row));
        }
        bulkRequest.setPreBuiltBatches(Map.of("heldindex", held, "unheldindex", unheld));

        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
        assertThat(e.getMessage(), containsString("[unheldindex] has " + numDocs + " rows but items hold only 0 of them"));
        assertThat(e.getMessage(), containsString("the first without one is row 0"));
    }

    /** The gap of one of several batches is found, and the batch it is in is the one that is named. */
    public void testRejectsGapInOneOfSeveralBatches() throws IOException {
        int numDocs = randomIntBetween(2, 20);
        EscfBatch complete = buildBatch(numDocs);
        EscfBatch withGap = buildBatch(numDocs);
        int rowWithoutItem = randomIntBetween(0, numDocs - 1);
        BulkRequest bulkRequest = new BulkRequest();
        for (int row = 0; row < numDocs; row++) {
            bulkRequest.add(rowRequest("completeindex", complete, row));
            if (row != rowWithoutItem) {
                bulkRequest.add(rowRequest("gapindex", withGap, row));
            }
        }
        bulkRequest.setPreBuiltBatches(Map.of("completeindex", complete, "gapindex", withGap));

        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
        assertThat(e.getMessage(), containsString("[gapindex]"));
        assertThat(e.getMessage(), containsString("the first without one is row " + rowWithoutItem));
    }

    /** Where an item went, and the tsid it was routed by. */
    private record Routed(ShardId shard, BytesRef tsid) {}

    /**
     * Routes the rows of a batch of {@code numDocs} rows to a time series index, the tsid of each calculated from its
     * columns, dropping the rows in {@code dropped} before they are routed. Returns where each row that was not dropped went,
     * by row.
     */
    private Map<Integer, Routed> routeTimeSeriesRows(int numDocs, IndexMetadata index, Set<Integer> dropped) throws IOException {
        ProjectMetadata project = projectWithDataStream(index);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = new BulkRequest();
        for (int row = 0; row < numDocs; row++) {
            IndexRequest request = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
            request.indexSource().setSourceRow(batch, row, XContentType.JSON);
            // The tsid is left to be calculated from the columns of the batch.
            request.setTimeSeriesTimestamp(IN_GEN_1);
            bulkRequest.add(request);
        }
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));
        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project, dropped);
        assertShardsAligned(requestsByShard, takeShardBatches(router));
        router.close();

        Map<Integer, Routed> routed = new HashMap<>();
        for (Map.Entry<ShardId, List<BulkItemRequest>> entry : requestsByShard.entrySet()) {
            for (BulkItemRequest item : entry.getValue()) {
                routed.put(item.id(), new Routed(entry.getKey(), ((IndexRequest) item.request()).tsid()));
            }
        }
        return routed;
    }

    /**
     * The rows that remain are routed as they are when no row is dropped. The routing of a batch with every row claimed does not
     * map rows to the items that claim them, and one with rows dropped does, so the two must not differ.
     */
    public void testDroppedRowsDoNotChangeHowTheOthersAreRouted() throws IOException {
        int numDocs = randomIntBetween(4, 40);
        IndexMetadata index = tsdbBackingIndex(1, randomIntBetween(2, 8), GEN_1_START, GEN_1_END);
        Set<Integer> dropped = new HashSet<>();
        int dropCount = randomIntBetween(1, numDocs - 1);
        while (dropped.size() < dropCount) {
            dropped.add(randomIntBetween(0, numDocs - 1));
        }

        Map<Integer, Routed> all = routeTimeSeriesRows(numDocs, index, Set.of());
        Map<Integer, Routed> remaining = routeTimeSeriesRows(numDocs, index, dropped);

        assertThat(all.size(), equalTo(numDocs));
        assertThat(remaining.size(), equalTo(numDocs - dropped.size()));
        for (Map.Entry<Integer, Routed> entry : remaining.entrySet()) {
            assertThat("routing of row " + entry.getKey(), entry.getValue(), equalTo(all.get(entry.getKey())));
        }
    }

    public void testRejectsRowBearingItemWithNoBatchForItsName() throws IOException {
        EscfBatch batch = buildBatch(1);
        // Carries a row but targets a name with no batch — e.g. because something rewrote _index.
        IndexRequest request = rowRequest("otherindex", batch, 0);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(request);
        bulkRequest.setPreBuiltBatches(Map.of("myindex", batch));
        IndexMetadata other = plainMetadata("otherindex", 1);
        ProjectMetadata project = project(plainMetadata("myindex", 1), other);
        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);

        IndexAbstraction ia = project.getIndicesLookup().get(request.index());
        BulkItemRequest item = new BulkItemRequest(0, request);
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> router.route(item, request, ia, other.getIndex(), IndexRouting.fromIndexMetadata(other), project, new HashMap<>())
        );
        assertThat(e.getMessage(), containsString("no pre-built batch was supplied for [otherindex]"));
        router.close();
    }

    public void testRejectsInlineItemForAnUnbatchedName() throws IOException {
        // Inline source in a bulk that carries batches: its shard's rows could not line up with its items.
        IndexRequest request = new IndexRequest("otherindex").id("doc-0").source(new HashMap<>());
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(request);
        bulkRequest.setPreBuiltBatches(Map.of("myindex", buildBatch(1)));
        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
        assertThat(e.getMessage(), containsString("must carry a source-row reference"));
        assertFalse(bulkRequest.hasPreBuiltBatches());
    }

    public void testRejectsNonIndexRequestItem() throws IOException {
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new DeleteRequest("myindex", "doc-0"));
        bulkRequest.setPreBuiltBatches(Map.of("myindex", buildBatch(1)));
        var e = expectThrows(IllegalArgumentException.class, () -> BatchRouterSet.create(bulkRequest, true, recycler));
        assertThat(e.getMessage(), containsString("cannot be mixed with pre-built source batches"));
        assertFalse(bulkRequest.hasPreBuiltBatches());
    }

    /**
     * Rows whose timestamps fall in different TSDB backing-index time ranges resolve to different
     * concrete write indices (two generations of the same data stream). Multi-index fan-out is now
     * supported, so routing must succeed and each backing index must receive exactly the rows that
     * belong to its time range.
     */
    public void testRowsSpanTwoBackingIndices() throws IOException {
        String gen2End = "2025-01-01T00:00:00Z";
        IndexMetadata gen1 = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        IndexMetadata gen2 = tsdbBackingIndex(2, 1, GEN_1_END, gen2End);
        ProjectMetadata project = projectWithDataStream(gen1, gen2);

        EscfBatch batch = buildBatch(2);
        Instant inGen2 = Instant.parse("2024-09-01T00:00:00Z");
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(tsdbRowRequest(DATA_STREAM, batch, 0, IN_GEN_1)); // row 0 → gen 1
        bulkRequest.add(tsdbRowRequest(DATA_STREAM, batch, 1, inGen2));   // row 1 → gen 2
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> shardBatches = takeShardBatches(router);

        // Each backing index has one shard and must receive exactly one row.
        assertThat("expected two shards (one per backing index)", shardBatches.size(), equalTo(2));
        ShardId gen1Shard = new ShardId(gen1.getIndex(), 0);
        ShardId gen2Shard = new ShardId(gen2.getIndex(), 0);
        assertThat("gen1 shard must have one row", shardBatches.get(gen1Shard).docCount(), equalTo(1));
        assertThat("gen2 shard must have one row", shardBatches.get(gen2Shard).docCount(), equalTo(1));
        assertShardsAligned(requestsByShard, shardBatches);
        router.close();
    }

    /**
     * A row without an item is skipped when the rows of one batch go to several backing indices too: the items that
     * remain are routed to the backing index of their timestamp, and their rows are the ones in the shard batches.
     */
    public void testDroppedRowWhenRowsSpanTwoBackingIndices() throws IOException {
        IndexMetadata gen1 = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        IndexMetadata gen2 = tsdbBackingIndex(2, 1, GEN_1_END, "2025-01-01T00:00:00Z");
        ProjectMetadata project = projectWithDataStream(gen1, gen2);

        Docs docs = buildDocs(4);
        Instant inGen2 = Instant.parse("2024-09-01T00:00:00Z");
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(tsdbRowRequest(DATA_STREAM, docs.batch(), 0, IN_GEN_1)); // gen 1
        bulkRequest.add(tsdbRowRequest(DATA_STREAM, docs.batch(), 1, inGen2)); // gen 2, dropped
        bulkRequest.add(tsdbRowRequest(DATA_STREAM, docs.batch(), 2, IN_GEN_1)); // gen 1
        bulkRequest.add(tsdbRowRequest(DATA_STREAM, docs.batch(), 3, inGen2)); // gen 2
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, docs.batch()));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project, Set.of(1));
        Map<ShardId, SourceBatch> shardBatches = takeShardBatches(router);

        assertThat(shardBatches.get(new ShardId(gen1.getIndex(), 0)).docCount(), equalTo(2));
        assertThat(shardBatches.get(new ShardId(gen2.getIndex(), 0)).docCount(), equalTo(1));
        assertShardsAligned(requestsByShard, shardBatches);
        // The rows that remain are the documents of the items that were routed, in the order they were routed.
        List<BulkItemRequest> routed = new ArrayList<>();
        requestsByShard.values().forEach(routed::addAll);
        routed.sort(java.util.Comparator.comparingInt(BulkItemRequest::id));
        assertThat(routed.stream().map(BulkItemRequest::id).toList(), equalTo(List.of(0, 2, 3)));
        int[] expectedRows = { 0, 2, 3 };
        for (int i = 0; i < routed.size(); i++) {
            IndexRequest request = (IndexRequest) routed.get(i).request();
            request.indexSource().ensureInlineSource();
            assertThat(asMap(request.indexSource().bytes()), equalTo(asMap(docs.sources().get(expectedRows[i]))));
        }
        router.close();
    }

    /**
     * Two backing indices with different shard counts: gen 1 has 2 shards, gen 2 has 3 shards,
     * giving 5 total partitions. Each shard that receives rows must be aligned with its items.
     */
    public void testTwoBackingIndicesScatterIntoFiveShards() throws IOException {
        String gen2End = "2025-01-01T00:00:00Z";
        IndexMetadata gen1 = tsdbBackingIndex(1, 2, GEN_1_START, GEN_1_END); // 2 shards
        IndexMetadata gen2 = tsdbBackingIndex(2, 3, GEN_1_END, gen2End);      // 3 shards
        ProjectMetadata project = projectWithDataStream(gen1, gen2);

        // 6 rows: rows 0–2 in gen 1's time range, rows 3–4 in gen 2's time range, row 5 back in gen 1.
        // The final gen-1 row exercises non-contiguous target assignments in rowTargets[].
        int numRows = 6;
        EscfBatch batch = buildBatch(numRows);
        Instant inGen2 = Instant.parse("2024-09-01T00:00:00Z");
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < 3; i++) {
            bulkRequest.add(tsdbRowRequest(DATA_STREAM, batch, i, IN_GEN_1));
        }
        for (int i = 3; i < 5; i++) {
            bulkRequest.add(tsdbRowRequest(DATA_STREAM, batch, i, inGen2));
        }
        bulkRequest.add(tsdbRowRequest(DATA_STREAM, batch, 5, IN_GEN_1));
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> shardBatches = takeShardBatches(router);

        // All rows must be accounted for across both backing indices.
        int totalRows = shardBatches.values().stream().mapToInt(SourceBatch::docCount).sum();
        assertThat("all rows must be accounted for", totalRows, equalTo(numRows));
        // No shard may belong to the wrong backing index.
        for (ShardId sid : shardBatches.keySet()) {
            boolean isGen1 = sid.getIndex().equals(gen1.getIndex());
            boolean isGen2 = sid.getIndex().equals(gen2.getIndex());
            assertTrue("shard " + sid + " belongs to neither backing index", isGen1 || isGen2);
        }
        assertShardsAligned(requestsByShard, shardBatches);
        router.close();
    }

    public void testRejectsNonMonotonicRowIndex() throws IOException {
        EscfBatch batch = buildBatch(3);
        BulkRequest bulkRequest = new BulkRequest();
        // Items in reverse row order — should fail on the second item.
        for (int i = 2; i >= 0; i--) {
            bulkRequest.add(rowRequest("myindex", batch, i));
        }
        bulkRequest.setPreBuiltBatches(Map.of("myindex", batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        ProjectMetadata project = project(plainMetadata("myindex", 1));
        var e = expectThrows(IllegalArgumentException.class, () -> routeAll(router, bulkRequest, project));
        assertThat(e.getMessage(), containsString("not strictly greater"));
        router.close();
    }

    /**
     * A provided batch without pre-computed {@code _tsid} is now supported: the columnar tsid
     * calculator derives the tsid from the dimension column ({@code "dim"}) in the batch. The
     * computed tsid must match what {@link IndexRouting.ExtractFromSource.ForIndexDimensions#buildTsid}
     * produces from the same source document.
     */
    public void testProvidedBatchWithoutTsidRoutesViaColumnarCalculation() throws IOException {
        IndexMetadata md = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        IndexRouting routing = IndexRouting.fromIndexMetadata(md);
        assertThat(routing, instanceOf(IndexRouting.ExtractFromSource.ForIndexDimensions.class));
        IndexRouting.ExtractFromSource.ForIndexDimensions dims = (IndexRouting.ExtractFromSource.ForIndexDimensions) routing;
        ProjectMetadata project = projectWithDataStream(md);

        // batch has {"dim": "d0", "val": 0} — "dim" is the declared dimension field.
        Docs docs = buildDocs(1);
        EscfBatch batch = docs.batch();
        IndexRequest request = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
        request.indexSource().setSourceRow(batch, 0, XContentType.JSON);
        request.setTimeSeriesTimestamp(IN_GEN_1); // no pre-computed tsid
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(request);
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project);

        // Tsid must have been computed and attached to the request.
        assertThat(request.tsid(), notNullValue());
        BytesRef expectedTsid = dims.buildTsid(XContentType.JSON, docs.sources().get(0));
        assertThat(request.tsid(), equalTo(expectedTsid));

        assertShardsAligned(requestsByShard, takeShardBatches(router));
        router.close();
    }

    public void testForIndexDimensionsWithTsidSucceeds() throws IOException {
        IndexMetadata md = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        ProjectMetadata project = projectWithDataStream(md);

        EscfBatch batch = buildBatch(1);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(tsdbRowRequest(DATA_STREAM, batch, 0, IN_GEN_1));
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project);
        assertShardsAligned(requestsByShard, takeShardBatches(router));
        router.close();
    }

    /** A single-shard pre-built batch is scattered into a new batch, so the router can release the original. */
    public void testSingleShardScattersIntoNewBatch() throws IOException {
        int numDocs = randomIntBetween(3, 20);
        Docs docs = buildDocs(numDocs);
        String index = randomIndexName();
        BulkRequest bulkRequest = buildBulkRequest(index, docs.batch(), numDocs);
        IndexMetadata md = plainMetadata(index, 1);
        ProjectMetadata project = project(md);

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> result = takeShardBatches(router);

        assertThat(result.size(), equalTo(1));
        assertNotSame(docs.batch(), result.get(new ShardId(md.getIndex(), 0)));
        assertShardsAligned(requestsByShard, result);

        // Each item now points at its row in the scattered batch and still materializes the document it was built from.
        for (int i = 0; i < numDocs; i++) {
            IndexRequest request = (IndexRequest) bulkRequest.requests.get(i);
            assertThat(request.indexSource().rowIndex(), equalTo(i));
            request.indexSource().ensureInlineSource();
            assertThat("row " + i + " content", asMap(request.indexSource().bytes()), equalTo(asMap(docs.sources().get(i))));
        }
        router.close();
    }

    /**
     * A single-shard index with one dropped row is scattered like any other. The dropped row goes to the discard
     * partition; the remaining rows land on the single shard and must be aligned with the routed items.
     */
    public void testSingleShardWithDroppedRowUsesDiscardPartition() throws IOException {
        int numDocs = randomIntBetween(2, 20);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = buildBulkRequest("myindex", batch, numDocs);
        IndexMetadata md = plainMetadata("myindex", 1);
        ProjectMetadata project = project(md);

        Set<Integer> dropped = Set.of(randomIntBetween(0, numDocs - 1));
        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project, dropped);
        assertFalse("at least one non-dropped row must land on the shard", requestsByShard.isEmpty());
        var shardBatches = takeShardBatches(router);
        assertThat(shardBatches.size(), equalTo(1));
        assertShardsAligned(requestsByShard, shardBatches);
        router.close();
    }

    /** More than one shard means the rows genuinely have to be split, whatever they happened to route to. */
    public void testMultiShardDoesNotPassThrough() throws IOException {
        int numDocs = randomIntBetween(10, 50);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = buildBulkRequest("myindex", batch, numDocs);
        ProjectMetadata project = project(plainMetadata("myindex", randomIntBetween(2, 5)));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> result = takeShardBatches(router);

        for (Map.Entry<ShardId, SourceBatch> entry : result.entrySet()) {
            assertNotSame("shard " + entry.getKey() + " was handed the whole batch", batch, entry.getValue());
        }
        assertShardsAligned(requestsByShard, result);
        router.close();
    }

    /**
     * A batch where some items carry a pre-computed {@code _tsid} and others do not violates the
     * all-or-none invariant enforced by
     * {@link IndexRouting.ExtractFromSource.ForIndexDimensions#indexShard(IndexRequest[], org.elasticsearch.sourcebatch.SourceBatch)}.
     * The violation is detected during {@code completeDeferredRouting}.
     */
    public void testMixedTsidBatchIsRejected() throws IOException {
        IndexMetadata md = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        ProjectMetadata project = projectWithDataStream(md);

        EscfBatch batch = buildBatch(2);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(tsdbRowRequest(DATA_STREAM, batch, 0, IN_GEN_1));  // has pre-set tsid
        IndexRequest withoutTsid = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
        withoutTsid.indexSource().setSourceRow(batch, 1, XContentType.JSON);
        withoutTsid.setTimeSeriesTimestamp(IN_GEN_1); // but no tsid
        bulkRequest.add(withoutTsid);
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        // The all-or-none tsid check fires during buildGrouping: both items are reported via the
        // onItemFailure callback and the returned grouping is empty.
        List<Exception> failures = new ArrayList<>();
        Map<ShardId, List<BulkItemRequest>> requestsByShard = new HashMap<>();
        int slot = 0;
        for (DocWriteRequest<?> req : bulkRequest.requests) {
            IndexRequest ir = (IndexRequest) req;
            BulkItemRequest item = new BulkItemRequest(slot++, ir);
            IndexAbstraction ia = project.getIndicesLookup().get(ir.index());
            Index idx = ir.getConcreteWriteIndex(ia, project);
            router.route(item, ir, ia, idx, IndexRouting.fromIndexMetadata(project.getIndexSafe(idx)), project, requestsByShard);
        }
        Map<ShardId, List<BulkItemRequest>> result = router.buildGrouping(requestsByShard, (item, e) -> failures.add(e));

        assertThat("grouping must be empty after tsid-consistency failure", result.isEmpty(), equalTo(true));
        assertThat("both items reported as failed", failures.size(), equalTo(2));
        assertThat(failures.get(0).getMessage(), containsString("Batch tsid consistency violation"));
        assertThat(takeShardBatches(router), equalTo(Map.of()));
        router.close();
    }

    /** A bulk with a single batch still checks the name every item targets, not just the first. */
    public void testSingleBatchStillValidatesNameAfterFirstItem() throws IOException {
        EscfBatch batch = buildBatch(2);
        IndexMetadata md = plainMetadata("myindex", 1);
        IndexMetadata other = plainMetadata("otherindex", 1);
        ProjectMetadata project = project(md, other);

        BulkRequest bulkRequest = new BulkRequest();
        IndexRequest rewritten = rowRequest("otherindex", batch, 1);
        bulkRequest.add(rowRequest("myindex", batch, 0));
        bulkRequest.add(rewritten);
        bulkRequest.setPreBuiltBatches(Map.of("myindex", batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        IndexRequest first = (IndexRequest) bulkRequest.requests.get(0);
        IndexRouting routing = IndexRouting.fromIndexMetadata(md);
        IndexAbstraction iaFirst = project.getIndicesLookup().get(first.index());
        Map<ShardId, List<BulkItemRequest>> requestsByShard = new HashMap<>();
        router.route(new BulkItemRequest(0, first), first, iaFirst, md.getIndex(), routing, project, requestsByShard);

        IndexAbstraction iaOther = project.getIndicesLookup().get(rewritten.index());
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> router.route(
                new BulkItemRequest(1, rewritten),
                rewritten,
                iaOther,
                other.getIndex(),
                IndexRouting.fromIndexMetadata(other),
                project,
                requestsByShard
            )
        );
        assertThat(e.getMessage(), containsString("no pre-built batch was supplied for [" + iaOther.getName() + "]"));
        router.close();
    }

    public void testSingleShardSecondShardBatchesCallFails() throws IOException {
        int numDocs = randomIntBetween(1, 10);
        EscfBatch batch = buildBatch(numDocs);
        BulkRequest bulkRequest = buildBulkRequest("myindex", batch, numDocs);
        ProjectMetadata project = project(plainMetadata("myindex", 1));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        routeAll(router, bulkRequest, project);
        Map<ShardId, SourceBatch> first = takeShardBatches(router);
        assertThat(first.size(), equalTo(1));

        // Second call must not hand the already-dispatched batch out again.
        var e = expectThrows(IllegalStateException.class, router::shardBatches);
        assertThat(e.getMessage(), containsString("already built"));
        router.close();
    }

    public void testColumnarRoutingFailureReportsAllItemsViaCallback() throws IOException {
        IndexMetadata md = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        ProjectMetadata project = projectWithDataStream(md);

        // Build a batch with two rows; neither has a pre-set tsid, so ColumnarTsidCalculator runs.
        // By adding an explicit routing value on the request we trigger checkNoRouting inside
        // ForIndexDimensions.indexShard, which throws before computing any tsid.
        Docs docs = buildDocs(2);
        EscfBatch batch = docs.batch();
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < 2; i++) {
            IndexRequest req = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
            req.indexSource().setSourceRow(batch, i, XContentType.JSON);
            req.setTimeSeriesTimestamp(IN_GEN_1);
            req.routing("forced-routing"); // triggers checkNoRouting inside indexShard
            bulkRequest.add(req);
        }
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        List<BulkItemRequest> failedItems = new ArrayList<>();
        List<Exception> failures = new ArrayList<>();
        Map<ShardId, List<BulkItemRequest>> requestsByShard = new HashMap<>();
        int slot = 0;
        for (DocWriteRequest<?> req : bulkRequest.requests) {
            IndexRequest ir = (IndexRequest) req;
            BulkItemRequest item = new BulkItemRequest(slot++, ir);
            IndexAbstraction ia = project.getIndicesLookup().get(ir.index());
            Index idx = ir.getConcreteWriteIndex(ia, project);
            router.route(item, ir, ia, idx, IndexRouting.fromIndexMetadata(project.getIndexSafe(idx)), project, requestsByShard);
        }
        Map<ShardId, List<BulkItemRequest>> result = router.buildGrouping(requestsByShard, (item, e) -> {
            failedItems.add(item);
            failures.add(e);
        });

        assertThat("grouping must be empty after routing failure", result.isEmpty(), equalTo(true));
        assertThat("all items reported as failed", failedItems.size(), equalTo(2));
        for (Exception e : failures) {
            assertThat(e, instanceOf(IllegalArgumentException.class));
        }
        // shardBatches must also be empty: no valid grouping exists to scatter.
        assertThat(takeShardBatches(router), equalTo(Map.of()));
        router.close();
    }

    /**
     * A TSDB batch where every item lacks a pre-computed {@code _tsid} routes correctly via
     * {@link org.elasticsearch.cluster.routing.ColumnarTsidCalculator}: the calculator derives the
     * tsid from the dimension column and {@link BatchModeRouter#buildGrouping} populates the
     * grouping without any failure callbacks being fired.
     */
    public void testColumnarRoutingSucceedsForBatchWithoutPrecomputedTsid() throws IOException {
        IndexMetadata md = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        ProjectMetadata project = projectWithDataStream(md);

        Docs docs = buildDocs(randomIntBetween(1, 10));
        EscfBatch batch = docs.batch();
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < docs.sources().size(); i++) {
            IndexRequest req = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
            req.indexSource().setSourceRow(batch, i, XContentType.JSON);
            req.setTimeSeriesTimestamp(IN_GEN_1); // no pre-set tsid
            bulkRequest.add(req);
        }
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var requestsByShard = routeAll(router, bulkRequest, project);

        assertThat("all rows must land on exactly one shard in a 1-shard index", requestsByShard.size(), equalTo(1));
        assertThat(requestsByShard.values().iterator().next().size(), equalTo(docs.sources().size()));
        assertShardsAligned(requestsByShard, takeShardBatches(router));
        router.close();
    }

    /**
     * {@link BatchModeRouter#preResolveTimestamps} reads epoch-millisecond LONG values from the
     * batch's {@code @timestamp} column and caches the canonical (second-truncated) bound on each
     * request. A sub-second input verifies that the truncation applies.
     */
    public void testPreResolveTimestampsFromLongColumn() throws IOException {
        IndexMetadata md = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        ProjectMetadata project = projectWithDataStream(md);

        Instant ts0 = Instant.parse("2024-02-01T12:34:56.789Z"); // sub-second precision
        Instant ts1 = IN_GEN_1;

        EscfBatch batch;
        try (EscfEncoder encoder = new EscfEncoder()) {
            for (Instant ts : List.of(ts0, ts1)) {
                XContentBuilder doc = JsonXContent.contentBuilder();
                doc.startObject();
                doc.field("dim", "d");
                doc.field("@timestamp", ts.toEpochMilli());
                doc.endObject();
                encoder.parseToScratch(BytesReference.bytes(doc), XContentType.JSON, LeafSink.NO_OP);
                encoder.commitScratchTo(0);
            }
            batch = encoder.buildPartition(0);
        }

        IndexRequest req0 = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
        req0.indexSource().setSourceRow(batch, 0, XContentType.JSON);
        IndexRequest req1 = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
        req1.indexSource().setSourceRow(batch, 1, XContentType.JSON);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(req0);
        bulkRequest.add(req1);
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        router.preResolveTimestamps(project, bulkRequest.requests());

        assertThat(req0.getTimeSeriesTimestamp(), equalTo(DataStream.getCanonicalTimestampBound(ts0)));
        assertThat(req1.getTimeSeriesTimestamp(), equalTo(DataStream.getCanonicalTimestampBound(ts1)));
        router.close();
    }

    /**
     * With several batches, only the router of a TSDB data stream resolves timestamps, from the rows of its own
     * items. The batch of a plain index in the same bulk has overlapping row indices and no {@code @timestamp}
     * column, and its items must neither reach the other router nor get a timestamp. Items are matched to routers by
     * the batch their row is in, not by the name they target, which can be date math. The resolved timestamps put the
     * two items in different backing indices.
     */
    public void testPreResolveTimestampsWithSeveralBatches() throws IOException {
        IndexMetadata gen1 = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        IndexMetadata gen2 = tsdbBackingIndex(2, 1, GEN_1_END, "2025-01-01T00:00:00Z");
        ProjectMetadata project = ProjectMetadata.builder(projectWithDataStream(gen1, gen2))
            .put(plainMetadata("plain-index", 1), false)
            .build();

        Instant ts0 = Instant.parse("2024-02-01T12:34:56.789Z"); // in generation 1
        Instant ts1 = Instant.parse("2024-09-01T00:00:00Z"); // in generation 2
        EscfBatch tsdbBatch;
        try (EscfEncoder encoder = new EscfEncoder()) {
            for (Instant ts : List.of(ts0, ts1)) {
                XContentBuilder doc = JsonXContent.contentBuilder();
                doc.startObject();
                doc.field("dim", "d");
                doc.field("@timestamp", ts.toEpochMilli());
                doc.endObject();
                encoder.parseToScratch(BytesReference.bytes(doc), XContentType.JSON, LeafSink.NO_OP);
                encoder.commitScratchTo(0);
            }
            tsdbBatch = encoder.buildPartition(0);
        }
        EscfBatch plainBatch = buildBatch(3);

        List<IndexRequest> tsdbRequests = new ArrayList<>();
        List<IndexRequest> plainRequests = new ArrayList<>();
        BulkRequest bulkRequest = new BulkRequest();
        for (int row = 0; row < 3; row++) {
            if (row < 2) {
                // The second item names its data stream with date math, which is not a name in the indices lookup.
                IndexRequest request = new IndexRequest(row == 0 ? DATA_STREAM : "<" + DATA_STREAM + "-{now/d}>").opType(
                    DocWriteRequest.OpType.CREATE
                );
                request.indexSource().setSourceRow(tsdbBatch, row, XContentType.JSON);
                tsdbRequests.add(request);
                bulkRequest.add(request);
            }
            IndexRequest request = rowRequest("plain-index", plainBatch, row);
            plainRequests.add(request);
            bulkRequest.add(request);
        }
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, tsdbBatch, "plain-index", plainBatch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        router.preResolveTimestamps(project, bulkRequest.requests());

        assertThat(tsdbRequests.get(0).getTimeSeriesTimestamp(), equalTo(DataStream.getCanonicalTimestampBound(ts0)));
        assertThat(tsdbRequests.get(1).getTimeSeriesTimestamp(), equalTo(DataStream.getCanonicalTimestampBound(ts1)));
        for (IndexRequest request : plainRequests) {
            assertThat(request.getTimeSeriesTimestamp(), nullValue());
        }
        // The timestamps are what selects the backing index of each item.
        IndexAbstraction dataStream = project.getIndicesLookup().get(DATA_STREAM);
        assertThat(tsdbRequests.get(0).getConcreteWriteIndex(dataStream, project), equalTo(gen1.getIndex()));
        assertThat(tsdbRequests.get(1).getConcreteWriteIndex(dataStream, project), equalTo(gen2.getIndex()));
        router.close();
    }

    /**
     * {@link BatchModeRouter#preResolveTimestamps} reads an ISO-8601 STRING value from the batch's
     * {@code @timestamp} column, parses it, and caches the canonical bound on the request.
     */
    public void testPreResolveTimestampsFromStringColumn() throws IOException {
        IndexMetadata md = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        ProjectMetadata project = projectWithDataStream(md);

        EscfBatch batch;
        try (EscfEncoder encoder = new EscfEncoder()) {
            XContentBuilder doc = JsonXContent.contentBuilder();
            doc.startObject();
            doc.field("dim", "d0");
            doc.field("@timestamp", IN_GEN_1.toString());
            doc.endObject();
            encoder.parseToScratch(BytesReference.bytes(doc), XContentType.JSON, LeafSink.NO_OP);
            encoder.commitScratchTo(0);
            batch = encoder.buildPartition(0);
        }

        IndexRequest req = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
        req.indexSource().setSourceRow(batch, 0, XContentType.JSON);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(req);
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        router.preResolveTimestamps(project, bulkRequest.requests());

        assertThat(req.getTimeSeriesTimestamp(), equalTo(DataStream.getCanonicalTimestampBound(IN_GEN_1)));
        router.close();
    }

    /**
     * {@link BatchModeRouter#preResolveTimestamps} handles a UNION {@code @timestamp} column.
     * Storing a LONG in one row and a STRING in another causes the ESCF encoder to promote the
     * column to UNION. Both rows must resolve to the correct canonical bound regardless of type.
     */
    public void testPreResolveTimestampsFromUnionColumn() throws IOException {
        IndexMetadata md = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        ProjectMetadata project = projectWithDataStream(md);

        Instant ts0 = IN_GEN_1;
        Instant ts1 = Instant.parse("2024-04-01T00:00:00Z");

        EscfBatch batch;
        try (EscfEncoder encoder = new EscfEncoder()) {
            // Row 0: LONG timestamp — seeds the column as LONG.
            XContentBuilder doc0 = JsonXContent.contentBuilder();
            doc0.startObject();
            doc0.field("dim", "d");
            doc0.field("@timestamp", ts0.toEpochMilli());
            doc0.endObject();
            encoder.parseToScratch(BytesReference.bytes(doc0), XContentType.JSON, LeafSink.NO_OP);
            encoder.commitScratchTo(0);

            // Row 1: STRING timestamp — promotes the column to UNION.
            XContentBuilder doc1 = JsonXContent.contentBuilder();
            doc1.startObject();
            doc1.field("dim", "d");
            doc1.field("@timestamp", ts1.toString());
            doc1.endObject();
            encoder.parseToScratch(BytesReference.bytes(doc1), XContentType.JSON, LeafSink.NO_OP);
            encoder.commitScratchTo(0);

            batch = encoder.buildPartition(0);
        }

        IndexRequest req0 = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
        req0.indexSource().setSourceRow(batch, 0, XContentType.JSON);
        IndexRequest req1 = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
        req1.indexSource().setSourceRow(batch, 1, XContentType.JSON);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(req0);
        bulkRequest.add(req1);
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        router.preResolveTimestamps(project, bulkRequest.requests());

        assertThat(req0.getTimeSeriesTimestamp(), equalTo(DataStream.getCanonicalTimestampBound(ts0)));
        assertThat(req1.getTimeSeriesTimestamp(), equalTo(DataStream.getCanonicalTimestampBound(ts1)));
        router.close();
    }

    /**
     * A TSDB batch with no {@code @timestamp} column throws during
     * {@link BatchModeRouter#preResolveTimestamps}: no column means no backing-index selection is
     * possible, so the batch is rejected early.
     */
    public void testPreResolveTimestampsMissingColumnThrows() throws IOException {
        IndexMetadata md = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        ProjectMetadata project = projectWithDataStream(md);

        // buildBatch produces {"dim": "d0", "val": 0} with no @timestamp.
        EscfBatch batch = buildBatch(1);
        IndexRequest req = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
        req.indexSource().setSourceRow(batch, 0, XContentType.JSON);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(req);
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var e = expectThrows(IllegalArgumentException.class, () -> router.preResolveTimestamps(project, bulkRequest.requests()));
        assertThat(e.getMessage(), containsString("@timestamp"));
        router.close();
    }

    /**
     * A batch where some requests carry a pre-set timestamp and some do not violates the all-or-none
     * invariant: either the producer supplies timestamps for every row, or none. A mix is rejected
     * during {@link BatchModeRouter#preResolveTimestamps}.
     */
    public void testPreResolveTimestampsMixedPresetThrows() throws IOException {
        IndexMetadata md = tsdbBackingIndex(1, 1, GEN_1_START, GEN_1_END);
        ProjectMetadata project = projectWithDataStream(md);

        EscfBatch batch = buildBatch(2);
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(tsdbRowRequest(DATA_STREAM, batch, 0, IN_GEN_1)); // has pre-set timestamp
        IndexRequest withoutTs = new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE);
        withoutTs.indexSource().setSourceRow(batch, 1, XContentType.JSON);
        bulkRequest.add(withoutTs); // no timestamp
        bulkRequest.setPreBuiltBatches(Map.of(DATA_STREAM, batch));

        BatchRouterSet router = BatchRouterSet.create(bulkRequest, true, recycler);
        var e = expectThrows(IllegalArgumentException.class, () -> router.preResolveTimestamps(project, bulkRequest.requests()));
        assertThat(e.getMessage(), containsString("mix of requests"));
        router.close();
    }

    public void testValidateRejectsRowBearingItemWithNoBatch() throws IOException {
        try (EscfBatch batch = buildBatch(1)) {
            ShardId shardId = new ShardId(new Index("myindex", "myindex-uuid"), 0);
            var requestsByShard = Map.of(shardId, List.of(new BulkItemRequest(0, rowRequest("myindex", batch, 0))));

            var e = expectThrows(IllegalStateException.class, () -> BatchModeRouter.validateBatchAlignment(requestsByShard, Map.of()));
            assertThat(e.getMessage(), containsString("would be indexed with an empty source"));
        }
    }

    public void testValidateRejectsRowCountMismatch() throws IOException {
        try (EscfBatch batch = buildBatch(2)) {
            ShardId shardId = new ShardId(new Index("myindex", "myindex-uuid"), 0);
            // Three items for a two-row batch.
            List<BulkItemRequest> items = List.of(
                new BulkItemRequest(0, rowRequest("myindex", batch, 0)),
                new BulkItemRequest(1, rowRequest("myindex", batch, 1)),
                new BulkItemRequest(2, rowRequest("myindex", batch, 1))
            );
            var e = expectThrows(
                IllegalStateException.class,
                () -> BatchModeRouter.validateBatchAlignment(Map.of(shardId, items), Map.of(shardId, batch))
            );
            assertThat(e.getMessage(), containsString("does not align with its items"));
        }
    }

    public void testValidatePassesForInlineSourceItems() {
        ShardId shardId = new ShardId(new Index("myindex", "myindex-uuid"), 0);
        var items = List.of(new BulkItemRequest(0, new IndexRequest("myindex").source(new HashMap<>())));
        BatchModeRouter.validateBatchAlignment(Map.of(shardId, items), Map.of());
    }
}
