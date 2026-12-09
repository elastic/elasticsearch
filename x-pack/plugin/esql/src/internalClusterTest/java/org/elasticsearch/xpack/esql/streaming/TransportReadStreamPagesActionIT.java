/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfBatchBuilder;
import org.elasticsearch.escf.EscfRowBuffer;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction.PageDocument;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction.Request;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction.Response;
import org.junit.Before;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.elasticsearch.search.SearchService.ALLOW_EXPENSIVE_QUERIES;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Reads of stored stream pages straight from the shard holding them. The tests write the pages and the metadata document of a
 * result themselves, in the layout of {@link EsqlStreamResultsIndexDescriptor}, so that a read can be checked at any point of a
 * result being written.
 */
public class TransportReadStreamPagesActionIT extends AbstractEsqlIntegTestCase {

    @Before
    public void requireStoredResults() {
        assumeTrue("stored results are behind a feature flag", EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
        assumeTrue("pages are written as columnar batches, behind a feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            // reads are charged to the request breaker, which the test cluster may otherwise make a no-op
            .put(
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(),
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getDefault(Settings.EMPTY)
            );
        // nodes refuse the setting while its feature flag is off, and the tests are skipped then
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        return settings.build();
    }

    /**
     * A read past the last page of a result that ended tells that it ended. A result that failed has no page count, and ends
     * wherever it stopped. The read of the last page tells that the result ends with it.
     */
    public void testReadPastEndedResultDoesNotWait() {
        String streamId = randomIdentifier();
        int pages = between(1, 4);
        StreamMetadata started = running(streamId);
        writeMetadata(started);
        writePages(streamId, 0, randomBlobs(pages));
        boolean failed = randomBoolean();
        writeMetadata(
            failed ? started.failed(false, 10, new IllegalStateException("boom")) : started.complete(false, 10, pages, pages * 10L)
        );
        refreshPages();

        Response response = client().execute(TransportReadStreamPagesAction.TYPE, Request.fromSeq(streamId, pages))
            .actionGet(TEST_REQUEST_TIMEOUT);
        try {
            assertTrue(response.resultEnded());
            assertThat(response.pages(), empty());
        } finally {
            response.decRef();
        }
        // the pages before the end are still read
        assertThat(readAll(streamId, 0).size(), equalTo(pages));
        assertTrue(resultEnded(Request.fromSeq(streamId, pages - 1)));
    }

    /**
     * A read returns the consecutive pages from the one asked for, up to the row limit. It tells that the result ended only if the
     * last page of the result is among them. The pages written by {@link #writePages} hold 10 rows each.
     */
    public void testReadReturnsPagesUpToRowLimit() {
        String streamId = randomIdentifier();
        int pagesWithinLimit = TransportReadStreamPagesAction.MAX_BATCH_ROWS / 10;
        int pages = pagesWithinLimit + between(1, 20);
        StreamMetadata started = running(streamId);
        writeMetadata(started);
        writePages(streamId, 0, sameSizeBlobs(pages, 10));
        writeMetadata(started.complete(false, 10, pages, pages * 10L));
        refreshPages();

        assertThat(seqsOf(Request.fromSeq(streamId, 0)), equalTo(seqs(0, pagesWithinLimit)));
        assertFalse(resultEnded(Request.fromSeq(streamId, 0)));
        int from = pages - between(1, pagesWithinLimit);
        assertThat(seqsOf(Request.fromSeq(streamId, from)), equalTo(seqs(from, pages)));
        assertTrue(resultEnded(Request.fromSeq(streamId, from)));
    }

    public void testReadReturnsPagesUpToByteLimit() {
        String within = randomIdentifier();
        int pageBytes = (int) (TransportReadStreamPagesAction.MAX_BATCH_BYTES * 2 / 5);
        writePages(within, 0, sameSizeBlobs(3, pageBytes));
        String over = randomIdentifier();
        writePages(over, 0, sameSizeBlobs(2, (int) TransportReadStreamPagesAction.MAX_BATCH_BYTES + 1));
        refreshPages();

        assertThat(seqsOf(Request.fromSeq(within, 0)), equalTo(seqs(0, 2)));
        assertThat(seqsOf(Request.fromSeq(within, 2)), equalTo(seqs(2, 3)));
        // the first page is read whatever its size
        assertThat(seqsOf(Request.fromSeq(over, 0)), equalTo(seqs(0, 1)));
    }

    /**
     * A read past the last page of a result that is still written is not answered as ended. Nor is the read of its last page so
     * far.
     */
    public void testReadPastRunningResultIsNotEnded() {
        String streamId = randomIdentifier();
        writeMetadata(running(streamId));
        writePages(streamId, 0, randomBlobs(2));
        refreshPages();
        assertFalse(resultEnded(Request.fromSeq(streamId, 1)));
        assertFalse(resultEnded(Request.fromSeq(streamId, 2)));
    }

    /**
     * The stream index is not refreshed while a stream runs. A read that finds nothing refreshes the shard, so the pages of a running
     * stream are read without anybody refreshing the index.
     */
    public void testReadOfRunningStreamRefreshesToFindPages() {
        String streamId = randomIdentifier();
        writeMetadata(running(streamId));
        int pages = between(1, 4);
        writePages(streamId, 0, randomBlobs(pages));

        assertThat(seqsOf(Request.fromSeq(streamId, 0)), equalTo(seqs(0, pages)));
        assertFalse(resultEnded(Request.fromSeq(streamId, pages)));
        // the metadata was written without a refresh, and the stream is still running
        writePages(streamId, pages, randomBlobs(1));
        assertThat(seqsOf(Request.fromSeq(streamId, pages)), equalTo(seqs(pages, pages + 1)));
    }

    /**
     * A read with a wait time waits for a write of its stream, and is not answered by a write of another stream.
     */
    public void testReadWaitsForWriteOfItsStream() throws Exception {
        String streamId = randomIdentifier();
        writeMetadata(running(streamId));
        ActionFuture<Response> read = client().execute(
            TransportReadStreamPagesAction.TYPE,
            Request.fromRow(streamId, 0, TimeValue.timeValueMinutes(1))
        );
        assertBusy(() -> assertThat(waitingReaders(), equalTo(1)));

        writePages(randomValueOtherThan(streamId, () -> randomIdentifier()), 0, randomBlobs(1));
        assertFalse(read.isDone());
        assertThat(waitingReaders(), equalTo(1));

        int pages = between(1, 4);
        writePages(streamId, 0, randomBlobs(pages));
        assertThat(pagesOf(read).stream().map(PageDocument::seq).toList(), equalTo(seqs(0, pages)));
        assertThat(waitingReaders(), equalTo(0));
    }

    /**
     * The end of a result is a write too: a read waiting for pages is answered with the end when there are none left.
     */
    public void testWaitingReadIsAnsweredWhenResultEnds() throws Exception {
        String streamId = randomIdentifier();
        StreamMetadata started = running(streamId);
        writeMetadata(started);
        writePages(streamId, 0, randomBlobs(2));
        ActionFuture<Response> read = client().execute(
            TransportReadStreamPagesAction.TYPE,
            Request.fromRow(streamId, 20, TimeValue.timeValueMinutes(1))
        );
        assertBusy(() -> assertThat(waitingReaders(), equalTo(1)));

        writeMetadata(started.complete(false, 10, 2, 20L));
        Response response = read.actionGet(TEST_REQUEST_TIMEOUT);
        try {
            assertTrue(response.resultEnded());
            assertThat(response.pages(), empty());
        } finally {
            response.decRef();
        }
    }

    /**
     * When the wait time is over, the read answers with what it finds, which may be nothing, and does not end the result.
     */
    public void testReadAnswersNothingWhenWaitTimeIsOver() {
        String streamId = randomIdentifier();
        writeMetadata(running(streamId));
        Request request = Request.fromRow(streamId, 0, TimeValue.timeValueMillis(between(1, 200)));
        assertThat(seqsOf(request), empty());
        assertFalse(resultEnded(request));
        assertThat(waitingReaders(), equalTo(0));
    }

    /**
     * Reading from a row starts at the page that holds it. The pages written by {@link #writePages} hold 10 rows each.
     */
    public void testReadFromRow() {
        String streamId = randomIdentifier();
        writePages(streamId, 0, randomBlobs(4));
        refreshPages();
        assertThat(firstSeqFromRow(streamId, 0), equalTo(0));
        assertThat(firstSeqFromRow(streamId, 9), equalTo(0));
        assertThat(firstSeqFromRow(streamId, 10), equalTo(1));
        assertThat(firstSeqFromRow(streamId, 39), equalTo(3));
        assertThat(firstSeqFromRow(streamId, 40), equalTo(-1));
        assertThat(firstSeqFromRow(streamId, Long.MAX_VALUE), equalTo(-1));
    }

    /**
     * A row before the first stored page is never stored: its read starts at the first stored page in all segments.
     */
    public void testReadFromRowBeforeStoredPages() {
        String streamId = randomIdentifier();
        writeMetadata(running(streamId));
        writePages(streamId, 3, randomBlobs(2));
        refreshPages();
        assertThat(firstSeqFromRow(streamId, 5), equalTo(3));

        // the later pages in another segment
        writePages(streamId, 5, randomBlobs(2));
        refreshPages();
        assertThat(firstSeqFromRow(streamId, 29), equalTo(3));
        assertThat(firstSeqFromRow(streamId, 30), equalTo(3));
    }

    public void testReadFromSeqBeforeStoredPages() {
        String streamId = randomIdentifier();
        int firstStored = between(1, 2 * TransportReadStreamPagesAction.MAX_BATCH_ROWS);
        int pages = firstStored + 2;
        StreamMetadata started = running(streamId);
        writeMetadata(started);
        writePages(streamId, firstStored, randomBlobs(2));
        writeMetadata(
            randomFrom(
                started.complete(false, 10, pages, pages * 10L),
                started.failed(false, 10, new IllegalStateException("boom")),
                started.canceled()
            )
        );
        refreshPages();

        {
            Response response = client().execute(
                TransportReadStreamPagesAction.TYPE,
                Request.fromSeq(streamId, between(0, firstStored - 1))
            ).actionGet(TEST_REQUEST_TIMEOUT);
            try {
                assertThat(response.pages().stream().map(PageDocument::seq).toList(), equalTo(seqs(firstStored, pages)));
                assertThat(response.resultEnded(), equalTo(true));
            } finally {
                response.decRef();
            }
        }
        {
            Response response = client().execute(TransportReadStreamPagesAction.TYPE, Request.fromRow(streamId, 0, TimeValue.ZERO))
                .actionGet(TEST_REQUEST_TIMEOUT);
            try {
                assertThat(response.pages().stream().map(PageDocument::seq).toList(), equalTo(seqs(firstStored, pages)));
                assertThat(response.resultEnded(), equalTo(true));
            } finally {
                response.decRef();
            }
        }
    }

    /**
     * A read of a page that is not visible finds none, so that the pages after it are read once it is.
     */
    public void testReadStopsAtMissingPage() {
        String streamId = randomIdentifier();
        int before = between(1, 4);
        writePages(streamId, 0, randomBlobs(before));
        writePages(streamId, before + 1, randomBlobs(between(1, 4)));
        refreshPages();

        List<PageDocument> pages = readAll(streamId, 0);
        assertThat(pages.stream().map(PageDocument::seq).toList(), equalTo(IntStream.range(0, before).boxed().toList()));
        assertThat(read(Request.fromSeq(streamId, before + 1)).seq(), equalTo(before + 1));
    }

    /**
     * The page of a read is charged to the request breaker: a page that trips it fails the read.
     */
    public void testReadChargesRequestBreaker() {
        String streamId = randomIdentifier();
        int pageBytes = 128 * 1024;
        writePages(streamId, 0, sameSizeBlobs(3, pageBytes));
        refreshPages();
        // replica recovery replays the pages on a node and charges the request breaker while it does
        ensureGreen(EsqlStreamResultsIndexDescriptor.INDEX);
        Request request = Request.fromSeq(streamId, 1).withMaxBytes(pageBytes + 1);
        long baseline = getRequestBreakerUsed();
        try {
            setRequestBreakerLimit(baseline + pageBytes * 2 - 1 + "b");
            assertThat(read(request).seq(), equalTo(1));

            setRequestBreakerLimit(pageBytes / 2 + "b");
            expectThrows(CircuitBreakingException.class, () -> read(request));
        } finally {
            setRequestBreakerLimit(null);
        }
    }

    /**
     * Pages that trip the breaker of the coordinating node fail the read there, without reading them again from another copy.
     */
    public void testCoordinatingBreakerTripDoesNotRetry() throws IOException {
        internalCluster().ensureAtLeastNumDataNodes(2);
        String coordinator = internalCluster().startCoordinatingOnlyNode(
            Settings.builder().put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), "16kb").build()
        );
        String streamId = randomIdentifier();
        writePages(streamId, 0, sameSizeBlobs(1, 64 * 1024));
        refreshPages();
        ensureGreen(EsqlStreamResultsIndexDescriptor.INDEX);
        AtomicInteger shardReads = new AtomicInteger();
        for (TransportService transportService : internalCluster().getInstances(TransportService.class)) {
            ((MockTransportService) transportService).addRequestHandlingBehavior(
                TransportReadStreamPagesAction.NAME + "[s]",
                (handler, request, channel, task) -> {
                    shardReads.incrementAndGet();
                    handler.messageReceived(request, channel, task);
                }
            );
        }
        try {
            expectThrows(
                CircuitBreakingException.class,
                () -> pageOf(client(coordinator).execute(TransportReadStreamPagesAction.TYPE, Request.fromSeq(streamId, 0)))
            );
            assertThat(shardReads.get(), equalTo(1));
        } finally {
            for (TransportService transportService : internalCluster().getInstances(TransportService.class)) {
                ((MockTransportService) transportService).clearAllRules();
            }
            internalCluster().stopNode(coordinator);
        }
    }

    /**
     * A read finds its pages among those of other results and across segments, from a page or from a row, also when expensive
     * queries are disabled: the fields of the index have doc values only.
     */
    public void testReadAmongResultsWithExpensiveQueriesDisabled() {
        List<String> streamIds = IntStream.range(0, between(2, 5)).mapToObj(i -> randomIdentifier()).toList();
        int batches = between(2, 4);
        int pagesPerBatch = between(1, 5);
        for (int b = 0; b < batches; b++) {
            for (String streamId : streamIds) {
                writePages(streamId, b * pagesPerBatch, randomBlobs(pagesPerBatch));
            }
            // a segment per batch
            refreshPages();
        }
        int pageCount = batches * pagesPerBatch;
        try {
            updateClusterSettings(Settings.builder().put(ALLOW_EXPENSIVE_QUERIES.getKey(), false));
            for (String streamId : streamIds) {
                int fromSeq = between(0, pageCount - 1);
                List<PageDocument> pages = readAll(streamId, fromSeq);
                assertThat(pages.stream().map(PageDocument::seq).toList(), equalTo(IntStream.range(fromSeq, pageCount).boxed().toList()));
                long row = randomLongBetween(0, pageCount * 10L - 1);
                assertThat(firstSeqFromRow(streamId, row), equalTo((int) (row / 10)));
            }
        } finally {
            updateClusterSettings(Settings.builder().putNull(ALLOW_EXPENSIVE_QUERIES.getKey()));
        }
    }

    /**
     * A result spanning many blocks of its fields' skippers, between other results in the same segment, is read from any page
     * or row.
     */
    public void testReadAcrossSkipperBlocks() {
        String streamId = "b" + randomAlphaOfLength(11);
        int pageCount = between(10_000, 20_000);
        writePages(streamId, 0, sameSizeBlobs(pageCount, 1));
        // the neighbors sort before and after the result, on its shard
        IndexRouting routing = IndexRouting.fromIndexMetadata(
            internalCluster().clusterService(internalCluster().getMasterName())
                .state()
                .metadata()
                .getProject(ProjectId.DEFAULT)
                .index(EsqlStreamResultsIndexDescriptor.INDEX)
        );
        int shardId = routing.getShard(streamId, streamId);
        String before = randomValueOtherThanMany(id -> routing.getShard(id, id) != shardId, () -> "a" + randomAlphaOfLength(11));
        String after = randomValueOtherThanMany(id -> routing.getShard(id, id) != shardId, () -> "c" + randomAlphaOfLength(11));
        int beforeCount = between(1, 5_000);
        int afterCount = between(1, 5_000);
        writePages(before, 0, sameSizeBlobs(beforeCount, 1));
        writePages(after, 0, sameSizeBlobs(afterCount, 1));
        ensureGreen(EsqlStreamResultsIndexDescriptor.INDEX);
        assertNoFailures(
            esqlClient().admin().indices().prepareForceMerge(EsqlStreamResultsIndexDescriptor.INDEX).setMaxNumSegments(1).get()
        );
        refreshPages();
        int copies = 0;
        for (IndicesService indices : internalCluster().getInstances(IndicesService.class)) {
            for (IndexService index : indices) {
                if (index.index().getName().equals(EsqlStreamResultsIndexDescriptor.INDEX) == false || index.hasShard(shardId) == false) {
                    continue;
                }
                try (Engine.Searcher searcher = index.getShard(shardId).acquireSearcher("test")) {
                    copies++;
                    assertThat(searcher.getLeafContexts().size(), equalTo(1));
                    LeafReaderContext leaf = searcher.getLeafContexts().getFirst();
                    assertThat(leaf.reader().numDocs(), equalTo(beforeCount + pageCount + afterCount));
                    for (String field : List.of(
                        EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD,
                        EsqlStreamResultsIndexDescriptor.PAGE_OFFSET_FIELD
                    )) {
                        assertThat(
                            field,
                            leaf.reader().getFieldInfos().fieldInfo(field).docValuesSkipIndexType(),
                            not(equalTo(DocValuesSkipIndexType.NONE))
                        );
                    }
                }
            }
        }
        assertThat(copies, greaterThan(0));
        for (int i = 0; i < 20; i++) {
            int fromSeq = between(0, pageCount - 1);
            assertThat(read(Request.fromSeq(streamId, fromSeq)).seq(), equalTo(fromSeq));
            long row = randomLongBetween(0, pageCount * 10L - 1);
            assertThat(firstSeqFromRow(streamId, row), equalTo((int) (row / 10)));
        }
        assertThat(read(Request.fromSeq(streamId, pageCount)), nullValue());
        assertThat(firstSeqFromRow(streamId, pageCount * 10L), equalTo(-1));
    }

    private static StreamMetadata running(String streamId) {
        return StreamMetadata.started(
            streamId,
            new TaskId("node", 1),
            Instant.now().plusSeconds(3600),
            ZoneOffset.UTC,
            List.of(new ColumnInfoImpl("v", "long", null)),
            Map.of(),
            List.of()
        );
    }

    /**
     * Writes the metadata document of a result, without refreshing.
     */
    private void writeMetadata(StreamMetadata metadata) {
        try {
            esqlClient().index(StreamMetadataDocument.indexRequest(metadata)).actionGet(TEST_REQUEST_TIMEOUT);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * Writes {@code blobs} as the pages of a result from {@code fromSeq}, of 10 rows each, in one pre-built batch, without
     * refreshing.
     */
    private void writePages(String streamId, int fromSeq, List<BytesRef> blobs) {
        try (EscfBatchBuilder builder = new EscfBatchBuilder(BytesRefRecycler.NON_RECYCLING_INSTANCE)) {
            BulkRequestBuilder bulk = esqlClient().prepareBulk();
            List<IndexRequest> requests = new ArrayList<>();
            byte[] id = streamId.getBytes(StandardCharsets.UTF_8);
            for (int i = 0; i < blobs.size(); i++) {
                int seq = fromSeq + i;
                EscfRowBuffer row = builder.beginRow();
                row.stringField(EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD, id, 0, id.length);
                row.longField(EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD, seq);
                row.longField(EsqlStreamResultsIndexDescriptor.PAGE_OFFSET_FIELD, seq * 10L);
                row.longField(EsqlStreamResultsIndexDescriptor.PAGE_SIZE_FIELD, 10);
                row.longField(EsqlStreamResultsIndexDescriptor.PAGE_TRANSPORT_VERSION_FIELD, 1);
                row.binaryField(EsqlStreamResultsIndexDescriptor.PAGE_FIELD, blobs.get(i));
                row.finishRow();
                builder.commit(0);
                requests.add(
                    new IndexRequest(EsqlStreamResultsIndexDescriptor.INDEX).id(streamId + "/" + seq)
                        .routing(streamId)
                        .opType(DocWriteRequest.OpType.CREATE)
                );
            }
            EscfBatch batch = builder.buildPartition(0);
            for (int r = 0; r < requests.size(); r++) {
                requests.get(r).indexSource().setSourceRow(batch, r, XContentType.JSON);
                bulk.add(requests.get(r));
            }
            bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.NONE);
            bulk.setPreBuiltBatches(Map.of(EsqlStreamResultsIndexDescriptor.INDEX, batch));
            assertNoFailures(bulk.get());
        }
    }

    private Client esqlClient() {
        return new OriginSettingClient(client(), ClientHelper.ESQL_ORIGIN);
    }

    /**
     * The readers waiting for a write on all nodes.
     */
    public static int waitingReaders() {
        int waiting = 0;
        for (StreamWriteNotifier notifier : internalCluster().getInstances(StreamWriteNotifier.class)) {
            waiting += notifier.waiterCount();
        }
        return waiting;
    }

    private void refreshPages() {
        esqlClient().admin().indices().prepareRefresh(EsqlStreamResultsIndexDescriptor.INDEX).get();
    }

    private static List<BytesRef> randomBlobs(int count) {
        List<BytesRef> blobs = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            blobs.add(new BytesRef(randomByteArrayOfLength(between(1, 1024))));
        }
        return blobs;
    }

    private static List<BytesRef> sameSizeBlobs(int count, int bytes) {
        List<BytesRef> blobs = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            blobs.add(new BytesRef(randomByteArrayOfLength(bytes)));
        }
        return blobs;
    }

    private int firstSeqFromRow(String streamId, long row) {
        PageDocument page = read(Request.fromRow(streamId, row, TimeValue.ZERO));
        return page == null ? -1 : page.seq();
    }

    private void setRequestBreakerLimit(String limit) {
        updateClusterSettings(Settings.builder().put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), limit));
    }

    /**
     * Returns the pages of a read and releases the response, which the future holds a reference to.
     */
    private static List<PageDocument> pagesOf(ActionFuture<Response> future) {
        Response response = future.actionGet(TEST_REQUEST_TIMEOUT);
        try {
            return response.pages();
        } finally {
            response.decRef();
        }
    }

    /**
     * Returns the first page of a read, or null if it found none.
     */
    private static PageDocument pageOf(ActionFuture<Response> future) {
        List<PageDocument> pages = pagesOf(future);
        return pages.isEmpty() ? null : pages.getFirst();
    }

    private List<Integer> seqsOf(Request request) {
        return pagesOf(client().execute(TransportReadStreamPagesAction.TYPE, request)).stream().map(PageDocument::seq).toList();
    }

    private static List<Integer> seqs(int from, int to) {
        return IntStream.range(from, to).boxed().toList();
    }

    private PageDocument read(Request request) {
        return pageOf(client().execute(TransportReadStreamPagesAction.TYPE, request));
    }

    private boolean resultEnded(Request request) {
        Response response = client().execute(TransportReadStreamPagesAction.TYPE, request).actionGet(TEST_REQUEST_TIMEOUT);
        try {
            return response.resultEnded();
        } finally {
            response.decRef();
        }
    }

    /**
     * Reads the pages from {@code fromSeq} batch by batch, until a page is not visible.
     */
    private List<PageDocument> readAll(String streamId, int fromSeq) {
        List<PageDocument> pages = new ArrayList<>();
        List<PageDocument> batch = pagesOf(client().execute(TransportReadStreamPagesAction.TYPE, Request.fromSeq(streamId, fromSeq)));
        while (batch.isEmpty() == false) {
            pages.addAll(batch);
            batch = pagesOf(client().execute(TransportReadStreamPagesAction.TYPE, Request.fromSeq(streamId, fromSeq + pages.size())));
        }
        return pages;
    }
}
