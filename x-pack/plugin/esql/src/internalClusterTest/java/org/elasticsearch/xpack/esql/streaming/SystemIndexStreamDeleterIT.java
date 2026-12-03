/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.apache.logging.log4j.Level;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.transport.RemoteTransportException;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * {@link SystemIndexStreamDeleter} against the real stream system index: the requests it sends, what they do to the documents of a stream,
 * and what it makes of the answers.
 */
public class SystemIndexStreamDeleterIT extends AbstractStreamDeleteIntegTestCase {

    /**
     * What the deleter relies on. The index is in columnar mode and is not refreshed on a schedule, so this checks that a delete by
     * id works on the documents the writer stored, alone and in a bulk, and that a realtime get no longer finds the document.
     */
    public void testDeleteByIdOnTheColumnarIndex() {
        Writer writer = createStream(streamId(randomNonNegativeLong()));
        String id = writer.id;
        int pages = randomIntBetween(1, 5);
        for (int p = 0; p < pages; p++) {
            writer.append(randomIntBetween(1, 10));
        }
        if (randomBoolean()) {
            indicesAdmin().prepareRefresh(INDEX).get();
        }

        // one document, by id
        var deleted = client().delete(new DeleteRequest(INDEX).id(pageId(id, 0)).routing(id)).actionGet();
        assertThat(deleted.getResult(), equalTo(DocWriteResponse.Result.DELETED));
        assertThat(pageExists(id, 0), is(false));
        // deleting it again finds nothing
        var again = client().delete(new DeleteRequest(INDEX).id(pageId(id, 0)).routing(id)).actionGet();
        assertThat(again.getResult(), equalTo(DocWriteResponse.Result.NOT_FOUND));

        // the rest, in a bulk
        BulkRequest bulk = new BulkRequest();
        bulk.add(new DeleteRequest(INDEX).id(id).routing(id));
        for (int seq = 0; seq < pages; seq++) {
            bulk.add(new DeleteRequest(INDEX).id(pageId(id, seq)).routing(id));
        }
        BulkResponse response = client().bulk(bulk).actionGet();
        assertThat(response.buildFailureMessage(), response.hasFailures(), is(false));
        BulkItemResponse[] items = response.getItems();
        assertThat(items[0].getResponse().getResult(), equalTo(DocWriteResponse.Result.DELETED));
        assertThat(items[1].getResponse().getResult(), equalTo(DocWriteResponse.Result.NOT_FOUND));
        for (int i = 2; i < items.length; i++) {
            assertThat(items[i].getResponse().getResult(), equalTo(DocWriteResponse.Result.DELETED));
        }
        assertThat(metadata(id), nullValue());
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(false));
        }
    }

    public void testDeleteRemovesMetadataAndPages() {
        int pages = randomIntBetween(1, 20);
        String id = completedStream(pages);

        assertThat(delete(streamDeleter(new StreamIndexClient()), metadata(id)), is(true));

        assertThat(metadata(id), nullValue());
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(false));
        }
    }

    /**
     * Two requests for a stream: the delete of the metadata document, then one bulk with a delete for each page. All of them are routed
     * by the stream id.
     */
    public void testDeleteIsOneDeleteThenOneRoutedBulk() {
        int pages = randomIntBetween(1, 20);
        String id = completedStream(pages);
        StreamIndexClient client = new StreamIndexClient();

        delete(streamDeleter(client), metadata(id));

        assertThat(client.requests(), hasSize(2));
        assertThat("the metadata document goes first, on its own", client.requests().get(0), instanceOf(DeleteRequest.class));
        DeleteRequest metadataDelete = client.deletes().get(0);
        assertThat(metadataDelete.id(), equalTo(id));
        assertThat(metadataDelete.index(), equalTo(INDEX));
        assertThat(metadataDelete.routing(), equalTo(id));
        List<DocWriteRequest<?>> items = client.bulks().get(0).requests();
        assertThat(items, hasSize(pages));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(items.get(seq).id(), equalTo(pageId(id, seq)));
        }
        for (DocWriteRequest<?> item : items) {
            assertThat(item.opType(), equalTo(DocWriteRequest.OpType.DELETE));
            assertThat(item.index(), equalTo(INDEX));
            assertThat(item.routing(), equalTo(id));
        }
    }

    public void testLargeStreamIsDeletedInSeveralBulks() {
        int batchSize = randomIntBetween(2, 5);
        int pages = randomIntBetween(batchSize, 4 * batchSize);
        String id = completedStream(pages);
        StreamIndexClient client = new StreamIndexClient();

        assertThat(delete(streamDeleter(client, batchSize), metadata(id)), is(true));

        assertThat(client.deletes(), hasSize(1));
        List<BulkRequest> bulks = client.bulks();
        assertThat(bulks, hasSize((pages + batchSize - 1) / batchSize));
        List<String> deleted = new ArrayList<>();
        for (BulkRequest bulk : bulks) {
            assertThat(bulk.requests().size() <= batchSize, is(true));
            bulk.requests().forEach(item -> deleted.add(item.id()));
        }
        List<String> expected = new ArrayList<>();
        for (int seq = 0; seq < pages; seq++) {
            expected.add(pageId(id, seq));
        }
        assertThat("every page once, in the order of the page numbers", deleted, equalTo(expected));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(false));
        }
    }

    public void testDeleteLeavesOtherStreams() {
        String deleted = completedStream(3);
        String other = completedStream(3);

        delete(streamDeleter(new StreamIndexClient()), metadata(deleted));

        assertThat(metadata(other).completionInfo().pages(), equalTo(3L));
        for (int seq = 0; seq < 3; seq++) {
            assertThat(pageExists(other, seq), is(true));
        }
    }

    /**
     * With "store: overflow" only the pages the client did not take right away are stored. So the page numbers of a stream have gaps,
     * and its number of pages counts them all. A page that is not there is nothing to delete, and nothing to report.
     */
    public void testDeleteOfStreamWithUnstoredPages() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).skip(randomIntBetween(1, 10)).append(randomIntBetween(1, 10));
        List<Integer> stored = new ArrayList<>(List.of(1));
        int pages = randomIntBetween(2, 12);
        for (int seq = 2; seq < pages; seq++) {
            if (randomBoolean()) {
                writer.append(randomIntBetween(1, 10));
                stored.add(seq);
            } else {
                writer.skip(randomIntBetween(1, 10));
            }
        }
        String id = writer.complete().id;
        StreamIndexClient client = new StreamIndexClient();

        try (MockLog mockLog = MockLog.capture(SystemIndexStreamDeleter.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "a page that was never stored is not a failure",
                    SystemIndexStreamDeleter.class.getCanonicalName(),
                    Level.WARN,
                    "*"
                )
            );
            assertThat(delete(streamDeleter(client, randomIntBetween(2, 5)), metadata(id)), is(true));
            mockLog.assertAllExpectationsMatched();
        }

        assertThat("one delete for each page number", pageDeletes(client), equalTo(pages));
        assertThat(metadata(id), nullValue());
        for (int seq : stored) {
            assertThat(pageExists(id, seq), is(false));
        }
    }

    /**
     * Pins today's behaviour: the number of pages is stored only with a stream that completed, so only the metadata document of a failed
     * or cancelled stream is deleted. See the TODO in {@link SystemIndexStreamDeleter#delete}.
     */
    public void testDeleteWithoutPageCountLeavesPages() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(2).append(2);
        String id = writer.id;
        if (randomBoolean()) {
            writer.cancel();
        } else {
            writer.fail(new IllegalStateException("the query failed"));
        }
        StreamIndexClient client = new StreamIndexClient();

        assertThat(delete(streamDeleter(client), metadata(id)), is(true));

        assertThat(metadata(id), nullValue());
        assertThat(client.bulks(), hasSize(0));
        assertThat("flip when the number of pages is always stored", pageExists(id, 0), is(true));
    }

    /**
     * The stored status does not tell whether a stream is still written: a stream whose writer failed, or whose node is gone, stays
     * running for ever. So a running stream is deleted like any other, and it is the caller that makes sure nothing writes it.
     */
    public void testStreamLeftRunningIsDeleted() {
        String id = createStream(streamId(randomNonNegativeLong())).append(2).id;
        StreamMetadata running = metadata(id);
        assertThat(running.status(), equalTo(StreamMetadata.Status.RUNNING));

        assertThat(delete(streamDeleter(new StreamIndexClient()), running), is(true));

        assertThat(metadata(id), nullValue());
    }

    /** The second of two deletes finds the metadata document gone, and says so. */
    public void testDeleteTwiceSecondIsFalse() {
        String id = completedStream(randomIntBetween(0, 3));
        StreamMetadata metadata = metadata(id);

        assertThat(delete(streamDeleter(new StreamIndexClient()), metadata), is(true));
        assertThat(delete(streamDeleter(new StreamIndexClient()), metadata), is(false));
    }

    public void testDeleteWithoutIndexIsFalse() {
        assertThat(indexExists(INDEX), is(false));
        assertThat(delete(streamDeleter(new StreamIndexClient()), neverStored()), is(false));
    }

    public void testDeleteIsFalseWhenDeleteFailsWithIndexNotFound() {
        boolean wrapped = randomBoolean();
        StreamIndexClient failing = new StreamIndexClient() {
            @Override
            protected void onDelete(DeleteRequest request, ActionListener<DeleteResponse> listener) {
                IndexNotFoundException notFound = new IndexNotFoundException(INDEX);
                listener.onFailure(wrapped ? new RemoteTransportException("simulated failure on another node", notFound) : notFound);
            }
        };
        assertThat(delete(streamDeleter(failing), neverStored()), is(false));
        assertThat(failing.bulks(), hasSize(0));
    }

    /**
     * The pages are deleted only after the metadata document: when its delete fails, the failure is passed on and no page is touched,
     * so the stream is still there as a whole.
     */
    public void testMetadataDeleteFailureIsPassedOnAndKeepsThePages() {
        int pages = randomIntBetween(1, 5);
        String id = completedStream(pages);
        ElasticsearchException failure = new ElasticsearchException("simulated failure of the delete");
        StreamIndexClient failing = new StreamIndexClient() {
            @Override
            protected void onDelete(DeleteRequest request, ActionListener<DeleteResponse> listener) {
                listener.onFailure(failure);
            }
        };

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(failing).delete(metadata(id), l));

        assertThat(e, sameInstance(failure));
        assertThat("no delete of a page was sent", failing.bulks(), hasSize(0));
        assertThat(metadata(id).completionInfo().pages(), equalTo((long) pages));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(true));
        }
    }

    /**
     * Without its metadata document the stream is gone for every reader, so a page that could not be deleted does not fail the delete.
     * It is logged, with one line for a bulk however many of its pages failed. After failed items the delete goes on with the next
     * bulk. After a bulk that failed as a whole it stops.
     */
    public void testPageDeleteFailureDoesNotFailTheDelete() {
        int batchSize = 3;
        int pages = randomIntBetween(batchSize + 1, 8);
        String id = completedStream(pages);
        boolean inTheFirstBulk = randomBoolean();
        // the first bulk holds the pages 0 to 2, the second one starts at page 3
        String itemsFailed = "failed to delete [3] pages of stream [" + id + "], the first is [" + pageId(id, 0) + "]";
        String bulkFailed = "failed to delete the pages [3] to [" + Math.min(pages, 2 * batchSize) + "] of stream [" + id + "]";
        StreamIndexClient failingPages = new StreamIndexClient() {
            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                boolean first = request.requests().get(0).id().equals(pageId(id, 0));
                if (first && inTheFirstBulk) {
                    // the index deletes the documents, and the answer says that the pages of this bulk failed
                    super.onBulk(
                        request,
                        listener.map(
                            response -> new BulkResponse(failAll(request, new ElasticsearchException("simulated failure of a page")), 1)
                        )
                    );
                } else if (first) {
                    super.onBulk(request, listener);
                } else {
                    // a later bulk fails as a whole
                    listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
                }
            }
        };

        try (MockLog mockLog = MockLog.capture(SystemIndexStreamDeleter.class)) {
            String loggerName = SystemIndexStreamDeleter.class.getCanonicalName();
            mockLog.addExpectation(new MockLog.SeenEventExpectation("the bulk that failed as a whole", loggerName, Level.WARN, bulkFailed));
            mockLog.addExpectation(
                inTheFirstBulk
                    ? new MockLog.SeenEventExpectation(
                        "one line for the failed pages of the first bulk",
                        loggerName,
                        Level.WARN,
                        itemsFailed
                    )
                    : new MockLog.UnseenEventExpectation("no failed page in the first bulk", loggerName, Level.WARN, itemsFailed)
            );
            assertThat(delete(streamDeleter(failingPages, batchSize), metadata(id)), is(true));
            mockLog.assertAllExpectationsMatched();
        }

        assertThat(metadata(id), nullValue());
        assertThat("the second bulk is sent whatever the first answered, and none after it", failingPages.bulks(), hasSize(2));
        for (int seq = 0; seq < pages; seq++) {
            // the index deleted what the first bulk held, whatever the answer said
            assertThat(pageExists(id, seq), is(seq >= batchSize));
        }
    }

    private boolean delete(SystemIndexStreamDeleter deleter, StreamMetadata metadata) {
        return safeAwait(l -> deleter.delete(metadata, l));
    }

    /** A completed stream with this many pages. */
    private String completedStream(int pages) {
        Writer writer = createStream(streamId(randomNonNegativeLong()));
        for (int p = 0; p < pages; p++) {
            writer.append(randomIntBetween(1, 10));
        }
        return writer.complete().id;
    }

    /** The metadata of a stream that was never stored. */
    private StreamMetadata neverStored() {
        StreamId streamId = streamId(randomNonNegativeLong());
        return StreamMetadata.started(
            streamId.encoded(),
            streamId.taskId(),
            Instant.ofEpochMilli(farFuture()),
            ZoneOffset.UTC,
            columns(),
            Map.of(),
            List.of()
        ).canceled();
    }

    /** How many pages the bulks sent through this client delete. */
    private static int pageDeletes(StreamIndexClient client) {
        return client.bulks().stream().mapToInt(bulk -> bulk.requests().size()).sum();
    }

    /** The response items of a bulk whose every item failed with {@code cause}. */
    private static BulkItemResponse[] failAll(BulkRequest request, Exception cause) {
        BulkItemResponse[] items = new BulkItemResponse[request.requests().size()];
        for (int i = 0; i < items.length; i++) {
            DocWriteRequest<?> item = request.requests().get(i);
            items[i] = BulkItemResponse.failure(i, DocWriteRequest.OpType.DELETE, new BulkItemResponse.Failure(INDEX, item.id(), cause));
        }
        return items;
    }
}
