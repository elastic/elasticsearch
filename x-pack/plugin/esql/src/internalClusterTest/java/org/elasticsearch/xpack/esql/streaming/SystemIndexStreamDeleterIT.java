/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.action.delete.TransportDeleteAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.TransportIndexAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;
import static org.hamcrest.Matchers.emptyArray;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * {@link SystemIndexStreamDeleter} against the real stream system index: the requests it sends, what they do to the documents of a stream,
 * and what it makes of the answers. The deleter runs on one node of the cluster.
 * <p>
 * A stream is deleted in this order: the metadata is tombstoned (its expiration is set to the past), the pages are deleted, and the
 * metadata is deleted last, only if every page is gone. A delete that fails leaves a tombstoned stream, which the next delete finishes.
 */
public class SystemIndexStreamDeleterIT extends AbstractEsqlIntegTestCase {

    /** The node the deleter runs on, and the node the stream ids of a test name. */
    private String nodeName;
    private String nodeId;

    @BeforeClass
    public static void requireBatchIndexing() {
        assumeTrue("the writer of a stream requires batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    /** The test cluster switches batch indexing off at random, and the writer of a stream cannot store anything without it. */
    @Before
    public void enableBatchIndexing() {
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
    }

    @After
    public void resetBatchIndexing() {
        updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
    }

    @Before
    public void chooseNode() {
        nodeName = randomFrom(internalCluster().getNodeNames());
        nodeId = internalCluster().getInstance(ClusterService.class, nodeName).localNode().getId();
    }

    /**
     * The index is in columnar mode and is not refreshed on a schedule, so this checks that a delete by id works on the documents the
     * writer stored, alone and in a bulk, and that a realtime get no longer finds the document.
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

    // bulk delete

    public void testDeleteRemovesMetadataAndPages() {
        int pages = randomIntBetween(1, 20);
        String id = completedStream(pages);

        assertThat(delete(streamDeleter(new StreamIndexClient()), metadata(id)), is(true));

        assertThat(metadata(id), nullValue());
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(false));
        }
    }

    public void testDeleteLeavesOtherStreams() {
        String deleted = completedStream(3);
        String other = completedStream(3);

        assertThat(delete(streamDeleter(new StreamIndexClient()), metadata(deleted)), is(true));

        assertThat(metadata(deleted), nullValue());
        for (int seq = 0; seq < 3; seq++) {
            assertThat(pageExists(deleted, seq), is(false));
        }
        assertThat(metadata(other).completionInfo().pages(), equalTo(3L));
        for (int seq = 0; seq < 3; seq++) {
            assertThat(pageExists(other, seq), is(true));
        }
    }

    public void testDeleteIsTombstoneThenOneRoutedBulkThenMetadataDelete() {
        int pages = randomIntBetween(1, 20);
        String id = completedStream(pages);
        StreamIndexClient client = new StreamIndexClient();

        delete(streamDeleter(client), metadata(id));

        assertThat(client.requests(), hasSize(3));
        assertThat("the tombstone goes first", client.requests().get(0), instanceOf(IndexRequest.class));
        IndexRequest tombstone = client.indexes().get(0);
        assertThat(tombstone.id(), equalTo(id));
        assertThat(tombstone.index(), equalTo(INDEX));
        assertThat(tombstone.routing(), equalTo(id));
        assertThat("then the pages, in one bulk", client.requests().get(1), instanceOf(BulkRequest.class));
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
        assertThat("the metadata document goes last, on its own", client.requests().get(2), instanceOf(DeleteRequest.class));
        DeleteRequest metadataDelete = client.deletes().get(0);
        assertThat(metadataDelete.id(), equalTo(id));
        assertThat(metadataDelete.index(), equalTo(INDEX));
        assertThat(metadataDelete.routing(), equalTo(id));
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

    // The status of the stream: a running stream needs force, and only a completed stream knows its number of pages

    /**
     * A final status is the last thing a writer stores, so a stream that holds one is no longer written and is deleted without
     * {@code force}. The status is picked at random among the final ones.
     */
    public void testStreamWithFinalStatusIsDeletedWithoutForce() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(2);
        switch (randomFrom(StreamMetadata.Status.COMPLETE, StreamMetadata.Status.FAILED, StreamMetadata.Status.CANCELED)) {
            case COMPLETE -> writer.complete();
            case FAILED -> writer.fail(new IllegalStateException("the query failed"));
            case CANCELED -> writer.cancel();
            default -> throw new AssertionError("not a final status");
        }

        assertThat(safeAwait(l -> streamDeleter(new StreamIndexClient()).delete(metadata(writer.id), false, l)), is(true));

        assertThat(metadata(writer.id), nullValue());
    }

    /**
     * A running stream may still be written: new pages may come, and its final status would create the metadata document again.
     * Without {@code force} the delete fails with a {@code 409 CONFLICT} before it sends anything, so the stream is left as it was.
     */
    public void testRunningStreamIsRejectedWhenNotForced() {
        String id = createStream(streamId(randomNonNegativeLong())).append(2).id;
        StreamMetadata running = metadata(id);
        assertThat(running.status(), equalTo(StreamMetadata.Status.RUNNING));
        StreamIndexClient client = new StreamIndexClient();

        ElasticsearchStatusException e = safeAwaitFailure(
            ElasticsearchStatusException.class,
            Boolean.class,
            l -> streamDeleter(client).delete(running, false, l)
        );

        assertThat(e.status(), equalTo(RestStatus.CONFLICT));
        assertThat(e.getMessage(), equalTo("stream [" + id + "] is still running"));
        assertThat(client.requests(), hasSize(0));
        assertThat(metadata(id).status(), equalTo(StreamMetadata.Status.RUNNING));
        assertThat(pageExists(id, 0), is(true));
    }

    /**
     * The stored status does not tell whether a stream is still written: a stream whose writer failed, or whose node is gone, may stay
     * running forever. With {@code force} it is only tombstoned, because a running stream has no number of pages and its pages are not
     * refreshed, so they cannot be found. Its pages and metadata stay for a reaper of expired streams, and a second delete changes nothing.
     */
    public void testForcedDeleteOfRunningStream() {
        int pages = randomIntBetween(0, 5);
        Writer writer = createStream(streamId(randomNonNegativeLong()));
        for (int p = 0; p < pages; p++) {
            writer.append(randomIntBetween(1, 10));
        }
        String id = writer.id;
        StreamMetadata running = metadata(id);
        assertThat(running.status(), equalTo(StreamMetadata.Status.RUNNING));
        StreamIndexClient client = new StreamIndexClient();

        assertThat(safeAwait(l -> streamDeleter(client).delete(running, true, l)), is(true));

        StreamMetadata tombstoned = metadata(id);
        assertThat(tombstoned, equalTo(running.withExpiration(tombstoned.expiration())));
        assertThat("the stream has expired", tombstoned.expiration().toEpochMilli(), lessThan(System.currentTimeMillis()));
        assertThat(client.indexes(), hasSize(1));
        assertThat(client.bulks(), hasSize(0));
        assertThat(client.deletes(), hasSize(0));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(true));
        }

        assertThat(safeAwait(l -> streamDeleter(client).delete(tombstoned, true, l)), is(true));
        assertThat("the stream has expired already: no new tombstone", client.indexes(), hasSize(1));
        assertThat(metadata(id), equalTo(tombstoned));
    }

    public void testDeleteOfFailedOrCanceledStreamDeletesPages() {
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
        assertThat(pageDeletes(client), equalTo(2));
        assertThat(pageExists(id, 0), is(false));
        assertThat(pageExists(id, 1), is(false));
    }

    /** How many pages the bulks sent through this client delete. */
    private static int pageDeletes(StreamIndexClient client) {
        return client.bulks().stream().mapToInt(bulk -> bulk.requests().size()).sum();
    }

    // Nothing left to delete: the listener gets false

    /**
     * A delete that stopped after some bulks left the stream tombstoned with the rest of its pages. The next delete sends every page
     * again and finishes it: the pages that are gone are {@code NOT_FOUND}, which is no failure.
     */
    public void testRetryAfterSomeBulksWereDeletedFinishesTheStream() {
        int batchSize = 2;
        int pages = randomIntBetween(3, 7);
        int bulks = (pages + batchSize - 1) / batchSize;
        int failingBulk = randomIntBetween(2, bulks);
        String id = completedStream(pages);
        AtomicInteger sent = new AtomicInteger();
        StreamIndexClient failsOneBulk = new StreamIndexClient() {
            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                if (sent.incrementAndGet() == failingBulk) {
                    listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
                } else {
                    super.onBulk(request, listener);
                }
            }
        };
        safeAwaitFailure(Boolean.class, l -> streamDeleter(failsOneBulk, batchSize).delete(metadata(id), false, l));
        assertThat("the stream is tombstoned, not gone", metadata(id), notNullValue());
        assertThat("the pages of the bulks before the failed one are gone", pageExists(id, 0), is(false));

        assertThat(safeAwait(l -> streamDeleter(new StreamIndexClient(), batchSize).delete(metadata(id), false, l)), is(true));

        assertThat(metadata(id), nullValue());
        for (int seq = 0; seq < pages; seq++) {
            assertThat("page " + seq + " is left without the metadata", pageExists(id, seq), is(false));
        }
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
        StreamIndexClient client = new StreamIndexClient();
        assertThat(delete(streamDeleter(client), neverStored()), is(false));
        assertThat(client.requests(), hasSize(0));
        assertThat("the delete did not create the index", indexExists(INDEX), is(false));
    }

    public void testDeleteIsFalseWhenDeleteOfMetadataFailsWithIndexNotFound() {
        String id = completedStream(randomIntBetween(0, 3));
        boolean wrapped = randomBoolean();
        StreamIndexClient failing = new StreamIndexClient() {
            @Override
            protected void onDelete(DeleteRequest request, ActionListener<DeleteResponse> listener) {
                IndexNotFoundException notFound = new IndexNotFoundException(INDEX);
                listener.onFailure(wrapped ? new RemoteTransportException("simulated failure on another node", notFound) : notFound);
            }
        };
        assertThat(delete(streamDeleter(failing), metadata(id)), is(false));
    }

    // The tombstone

    public void testTombstoneOnlyChangesTheExpiration() {
        int pages = randomIntBetween(1, 5);
        Writer writer = createStream(streamId(randomNonNegativeLong()));
        for (int p = 0; p < pages; p++) {
            writer.append(randomIntBetween(1, 10));
        }
        // the failure of a stream that failed is stored in the metadata too
        switch (randomFrom(StreamMetadata.Status.COMPLETE, StreamMetadata.Status.FAILED, StreamMetadata.Status.CANCELED)) {
            case COMPLETE -> writer.complete();
            case FAILED -> writer.fail(new IllegalStateException("the query failed"));
            case CANCELED -> writer.cancel();
            default -> throw new AssertionError("not a final status");
        }
        String id = writer.id;
        StreamMetadata before = metadata(id);
        long now = System.currentTimeMillis();
        StreamIndexClient failingBulks = new StreamIndexClient() {
            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
            }
        };

        safeAwaitFailure(Boolean.class, l -> streamDeleter(failingBulks, 100, () -> now).delete(before, false, l));

        StreamMetadata after = metadata(id);
        assertThat(after, equalTo(before.withExpiration(Instant.ofEpochMilli(now - 1))));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(true));
        }
    }

    public void testDeleteOfExpiredStreamWritesNoTombstone() {
        String id = completedStream(randomIntBetween(0, 3));
        StreamMetadata stored = metadata(id);
        long expiration = stored.expiration().toEpochMilli();
        StreamIndexClient client = new StreamIndexClient();

        long afterExpiration = expiration + randomLongBetween(1, 1_000_000);
        assertThat(safeAwait(l -> streamDeleter(client, 100, () -> afterExpiration).delete(stored, false, l)), is(true));

        assertThat(client.indexes(), hasSize(0));
        assertThat(metadata(id), nullValue());
    }

    public void testTombstoneIsBeforeNowEvenForAStreamAboutToExpire() {
        String id = completedStream(1);
        StreamMetadata stored = metadata(id);
        long now = stored.expiration().toEpochMilli() - randomLongBetween(0, 1);
        StreamIndexClient failingBulks = new StreamIndexClient() {
            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
            }
        };

        safeAwaitFailure(Boolean.class, l -> streamDeleter(failingBulks, 100, () -> now).delete(stored, false, l));

        assertThat(failingBulks.indexes(), hasSize(1));
        assertThat(metadata(id).expiration().toEpochMilli(), equalTo(now - 1));
    }

    public void testTombstoneFailureDeletesNothing() {
        int pages = randomIntBetween(1, 5);
        String id = completedStream(pages);
        StreamMetadata before = metadata(id);
        Exception failure = new EsRejectedExecutionException("simulated rejection of the tombstone");
        StreamIndexClient failing = new StreamIndexClient() {
            @Override
            protected void onIndex(IndexRequest request, ActionListener<DocWriteResponse> listener) {
                listener.onFailure(failure);
            }
        };

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(failing).delete(before, randomBoolean(), l));

        assertThat(e, sameInstance(failure));
        assertThat(failing.bulks(), hasSize(0));
        assertThat(failing.deletes(), hasSize(0));
        assertThat("the stream is as it was", metadata(id), equalTo(before));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(true));
        }
    }

    public void testInterruptedDeleteIsFinishedByTheNextDelete() {
        int batchSize = 3;
        int pages = randomIntBetween(batchSize + 1, 3 * batchSize);
        String id = completedStream(pages);
        StreamIndexClient failing = new StreamIndexClient() {
            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
            }
        };
        safeAwaitFailure(Boolean.class, l -> streamDeleter(failing, batchSize).delete(metadata(id), false, l));
        assertThat("the stream is still found, with all its pages", metadata(id), notNullValue());

        StreamIndexClient healthy = new StreamIndexClient();
        assertThat(safeAwait(l -> streamDeleter(healthy, batchSize).delete(metadata(id), false, l)), is(true));

        assertThat(healthy.indexes().size(), equalTo(0)); // it has expired already: no new tombstone
        assertThat(metadata(id), nullValue());
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(false));
        }
    }

    // Stored state and concurrency

    public void testUnparsableMetadataFailsTheDeleteAndDeletesNothing() {
        int pages = randomIntBetween(1, 3);
        String id = completedStream(pages);
        StreamMetadata valid = metadata(id);
        Map<String, Object> source = new HashMap<>(storeClient().prepareGet(INDEX, id).setRouting(id).get().getSourceAsMap());
        source.put(STREAM_STATUS, "FROM_A_NEWER_NODE");
        storeClient().prepareIndex(INDEX).setId(id).setRouting(id).setSource(source).get();
        StreamIndexClient client = new StreamIndexClient();

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(client).delete(valid, randomBoolean(), l));

        assertThat(e, instanceOf(IllegalArgumentException.class));
        assertThat(client.requests(), hasSize(0));
        assertThat(
            storeClient().prepareGet(INDEX, id).setRouting(id).get().getSourceAsMap().get(STREAM_STATUS),
            equalTo("FROM_A_NEWER_NODE")
        );
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(true));
        }
    }

    /** The tombstone is conditional on the version that was read: after another delete finished, the delete finds the stream gone. */
    public void testDeleteThatLosesTheRaceToAnotherDeleteDoesNotRecreateTheStream() {
        int pages = randomIntBetween(1, 5);
        String id = completedStream(pages);
        StreamMetadata stored = metadata(id);
        AtomicReference<Runnable> heldTombstone = new AtomicReference<>();
        StreamIndexClient holding = new StreamIndexClient() {
            @Override
            protected void onIndex(IndexRequest request, ActionListener<DocWriteResponse> listener) {
                heldTombstone.set(() -> super.onIndex(request, listener));
            }
        };
        PlainActionFuture<Boolean> slow = new PlainActionFuture<>();
        streamDeleter(holding).delete(stored, false, slow);
        assertTrue("the tombstone is held", waitUntil(() -> heldTombstone.get() != null));

        assertThat("the other delete finishes the stream", delete(streamDeleter(new StreamIndexClient()), stored), is(true));
        assertThat(metadata(id), nullValue());
        heldTombstone.get().run();

        assertThat(slow.actionGet(SAFE_AWAIT_TIMEOUT), is(false));
        assertThat(metadata(id), nullValue());
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(false));
        }
    }

    public void testDeleteWhenSomePagesAreGoneAlready() {
        int pages = randomIntBetween(3, 8);
        String id = completedStream(pages);
        int gone = randomIntBetween(0, pages - 1);
        client().delete(new DeleteRequest(INDEX).id(pageId(id, gone)).routing(id)).actionGet();

        assertThat(delete(streamDeleter(new StreamIndexClient()), metadata(id)), is(true));

        assertThat(metadata(id), nullValue());
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(false));
        }
    }

    public void testConcurrentDeleteThatFailsMidwayLeavesNoPageWithoutMetadata() {
        int batchSize = 2;
        int pages = randomIntBetween(3, 6);
        String id = completedStream(pages);
        StreamMetadata stored = metadata(id);
        AtomicReference<Runnable> heldBulk = new AtomicReference<>();
        AtomicInteger bulks = new AtomicInteger();
        StreamIndexClient first = new StreamIndexClient() {
            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                if (bulks.incrementAndGet() == 1) {
                    super.onBulk(request, listener);
                } else {
                    heldBulk.set(() -> listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages")));
                }
            }
        };
        PlainActionFuture<Boolean> firstResult = new PlainActionFuture<>();
        streamDeleter(first, batchSize).delete(stored, false, firstResult);
        assertTrue("the second bulk of the first delete is held", waitUntil(() -> heldBulk.get() != null));

        assertThat(delete(streamDeleter(new StreamIndexClient(), batchSize), stored), is(true));
        heldBulk.get().run();
        expectThrows(ElasticsearchException.class, () -> firstResult.actionGet(SAFE_AWAIT_TIMEOUT));

        assertThat(metadata(id), nullValue());
        for (int seq = 0; seq < pages; seq++) {
            assertThat("page " + seq + " is left without the metadata", pageExists(id, seq), is(false));
        }
    }

    public void testForcedDeleteOfRunningStreamLeavesOtherStreams() {
        Writer tombstoned = createStream(streamId(randomNonNegativeLong())).append(2).append(2);
        Writer other = createStream(streamId(randomNonNegativeLong())).append(2).append(2);
        StreamMetadata otherBefore = metadata(other.id);
        assertThat(safeAwait(l -> streamDeleter(new StreamIndexClient()).delete(metadata(tombstoned.id), true, l)), is(true));
        assertThat(metadata(other.id), equalTo(otherBefore));
        assertThat(pageExists(other.id, 0), is(true));
        assertThat(pageExists(other.id, 1), is(true));
    }

    public void testLaterTombstoneDoesNotReplaceEarlierOne() {
        String id = completedStream(2);
        StreamMetadata stored = metadata(id);
        long first = stored.expiration().toEpochMilli() - 100_000;
        long second = first + 1_000;
        AtomicReference<Runnable> heldTombstone = new AtomicReference<>();
        StreamIndexClient later = new StreamIndexClient() {
            @Override
            protected void onIndex(IndexRequest request, ActionListener<DocWriteResponse> listener) {
                heldTombstone.set(() -> super.onIndex(request, listener));
            }

            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
            }
        };
        PlainActionFuture<Boolean> laterResult = new PlainActionFuture<>();
        streamDeleter(later, 100, () -> second).delete(stored, false, laterResult);
        assertTrue("the later tombstone is held", waitUntil(() -> heldTombstone.get() != null));
        StreamIndexClient failingBulks = new StreamIndexClient() {
            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
            }
        };
        safeAwaitFailure(Boolean.class, l -> streamDeleter(failingBulks, 100, () -> first).delete(stored, false, l));
        assertThat(metadata(id).expiration().toEpochMilli(), equalTo(first - 1));

        heldTombstone.get().run();
        expectThrows(ElasticsearchException.class, () -> laterResult.actionGet(SAFE_AWAIT_TIMEOUT));

        assertThat(metadata(id).expiration().toEpochMilli(), equalTo(first - 1));
    }

    /** A tombstone that conflicts every time is retried a limited number of times, then the conflict is passed on: the delete ends. */
    public void testConflictsOfTheTombstoneAreRetriedAFewTimes() {
        String id = completedStream(randomIntBetween(1, 3));
        StreamMetadata before = metadata(id);
        StreamIndexClient conflicting = new StreamIndexClient() {
            @Override
            protected void onIndex(IndexRequest request, ActionListener<DocWriteResponse> listener) {
                listener.onFailure(new VersionConflictEngineException(new ShardId(INDEX, "_na_", 0), id, "simulated conflict"));
            }
        };

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(conflicting).delete(before, false, l));

        assertThat(e, instanceOf(VersionConflictEngineException.class));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.CONFLICT));
        assertThat("a tombstone for each read", conflicting.indexes(), hasSize(SystemIndexStreamDeleter.MAX_DELETE_ATTEMPTS));
        assertThat(conflicting.bulks(), hasSize(0));
        assertThat(conflicting.deletes(), hasSize(0));
        assertThat("the stream is as it was", metadata(id), equalTo(before));
    }

    // Failures: passed on to the listener

    public void testMetadataDeleteFailureIsPassedOn() {
        int pages = randomIntBetween(1, 5);
        String id = completedStream(pages);
        ElasticsearchException failure = new ElasticsearchException("simulated failure of the delete");
        StreamIndexClient failing = new StreamIndexClient() {
            @Override
            protected void onDelete(DeleteRequest request, ActionListener<DeleteResponse> listener) {
                listener.onFailure(failure);
            }
        };

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(failing).delete(metadata(id), randomBoolean(), l));

        assertThat(e, sameInstance(failure));
        StreamMetadata stored = metadata(id);
        assertThat("the metadata document is still there", stored, notNullValue());
        assertThat(stored.expiration().toEpochMilli(), lessThan(System.currentTimeMillis()));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(false));
        }

        assertThat(delete(streamDeleter(new StreamIndexClient()), stored), is(true));
        assertThat(metadata(id), nullValue());
    }

    public void testPageFailureStopsLaterBulks() {
        int batchSize = 3;
        int pages = randomIntBetween(batchSize + 1, 3 * batchSize);
        int bulks = (pages + batchSize - 1) / batchSize;
        int failedBulk = randomIntBetween(0, bulks - 1);
        long firstFailedPage = (long) failedBulk * batchSize;
        String id = completedStream(pages);
        ElasticsearchException pageFailure = new ElasticsearchException("simulated failure of a page");
        StreamIndexClient failingPages = new StreamIndexClient() {
            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                if (request.requests().get(0).id().equals(pageId(id, firstFailedPage))) {
                    listener.onResponse(new BulkResponse(failAll(request, pageFailure), 1));
                } else {
                    super.onBulk(request, listener);
                }
            }
        };

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(failingPages, batchSize).delete(metadata(id), randomBoolean(), l));

        long failedInTheBulk = Math.min(batchSize, pages - firstFailedPage);
        assertThat(
            e.getMessage(),
            equalTo(
                "failed to delete ["
                    + failedInTheBulk
                    + "] pages of stream ["
                    + id
                    + "], the first is ["
                    + pageId(id, firstFailedPage)
                    + "]"
            )
        );
        assertThat(e.getCause(), sameInstance(pageFailure));
        assertThat("the stream is kept for a retry", metadata(id), notNullValue());
        assertThat("the metadata is deleted only when all pages are", failingPages.deletes(), hasSize(0));
        assertThat("no bulk after the one that failed", failingPages.bulks(), hasSize(failedBulk + 1));
        for (int seq = 0; seq < pages; seq++) {
            // the bulks before the failed one deleted their pages
            assertThat(pageExists(id, seq), is(seq >= firstFailedPage));
        }
    }

    public void testBulkFailureStopsLaterBulks() {
        int batchSize = 3;
        int pages = randomIntBetween(batchSize + 1, 4 * batchSize);
        int bulks = (pages + batchSize - 1) / batchSize;
        int failedBulk = randomIntBetween(0, bulks - 1);
        long firstFailedPage = (long) failedBulk * batchSize;
        long lastFailedPage = Math.min(pages, firstFailedPage + batchSize) - 1;
        String id = completedStream(pages);
        ElasticsearchException bulkFailure = new ElasticsearchException("simulated failure of a bulk of pages");
        StreamIndexClient failingBulk = new StreamIndexClient() {
            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                if (request.requests().get(0).id().equals(pageId(id, firstFailedPage))) {
                    listener.onFailure(bulkFailure);
                } else {
                    super.onBulk(request, listener);
                }
            }
        };

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(failingBulk, batchSize).delete(metadata(id), randomBoolean(), l));

        assertThat(
            e.getMessage(),
            equalTo("failed to delete the pages [" + firstFailedPage + "] to [" + lastFailedPage + "] of stream [" + id + "]")
        );
        assertThat(e.getCause(), sameInstance(bulkFailure));
        assertThat(e.getSuppressed(), emptyArray());
        assertThat("the stream is kept for a retry", metadata(id), notNullValue());
        assertThat("the metadata is deleted only when all pages are", failingBulk.deletes(), hasSize(0));
        assertThat("no bulk after the one that failed", failingBulk.bulks(), hasSize(failedBulk + 1));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(seq >= firstFailedPage));
        }
    }

    /**
     * A failed delete has the status of its cause, not a 500 that would page the on-call, whether the cause fails a page of a bulk or the
     * whole bulk. The cause is one of several exceptions, each with a status other than 500.
     */
    public void testFailuresHaveTheStatusOfTheirCause() {
        int batchSize = 3;
        boolean wholeBulk = randomBoolean();
        String id = completedStream(randomIntBetween(1, batchSize));
        Map<RestStatus, Exception> causes = Map.of(
            RestStatus.TOO_MANY_REQUESTS,
            new EsRejectedExecutionException("simulated rejection"),
            RestStatus.BAD_REQUEST,
            new IllegalArgumentException("simulated bad request"),
            RestStatus.NOT_FOUND,
            new ResourceNotFoundException("simulated missing resource"),
            RestStatus.SERVICE_UNAVAILABLE,
            new ElasticsearchStatusException("simulated unavailability", RestStatus.SERVICE_UNAVAILABLE)
        );
        RestStatus expected = randomFrom(causes.keySet());
        Exception cause = causes.get(expected);
        StreamIndexClient failing = new StreamIndexClient() {
            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                if (wholeBulk) {
                    listener.onFailure(cause);
                } else {
                    listener.onResponse(new BulkResponse(failAll(request, cause), 1));
                }
            }
        };

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(failing, batchSize).delete(metadata(id), randomBoolean(), l));

        assertThat(ExceptionsHelper.status(e), equalTo(expected));
    }

    // Helpers

    /** Deletes a stream that has a final status, for which {@code force} makes no difference. */
    private boolean delete(SystemIndexStreamDeleter deleter, StreamMetadata metadata) {
        return safeAwait(l -> deleter.delete(metadata, randomBoolean(), l));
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
        ).canceled(0, 0, 0);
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

    /**
     * The client the deleter uses: the client of the node, which a test may wrap to see, fail or delay the delete and bulk requests a
     * delete sends to the stream index. It holds no documents, every request it lets through is answered by the real index.
     */
    private class StreamIndexClient extends FilterClient {

        private final List<ActionRequest> requests = Collections.synchronizedList(new ArrayList<>());

        StreamIndexClient() {
            super(client(nodeName));
        }

        @Override
        @SuppressWarnings("unchecked") // the response type of the delete action is DeleteResponse, of the bulk action BulkResponse
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (action == TransportIndexAction.TYPE) {
                requests.add(request);
                onIndex((IndexRequest) request, (ActionListener<DocWriteResponse>) listener);
            } else if (action == TransportDeleteAction.TYPE) {
                requests.add(request);
                onDelete((DeleteRequest) request, (ActionListener<DeleteResponse>) listener);
            } else if (action == TransportBulkAction.TYPE) {
                requests.add(request);
                onBulk((BulkRequest) request, (ActionListener<BulkResponse>) listener);
            } else {
                super.doExecute(action, request, listener);
            }
        }

        /** Sends the tombstone to the index. A test overrides this to fail it. */
        protected void onIndex(IndexRequest request, ActionListener<DocWriteResponse> listener) {
            super.doExecute(TransportIndexAction.TYPE, request, listener);
        }

        /** Sends the delete of one document to the index. A test overrides this to fail it. */
        protected void onDelete(DeleteRequest request, ActionListener<DeleteResponse> listener) {
            super.doExecute(TransportDeleteAction.TYPE, request, listener);
        }

        /** Sends a bulk to the index. A test overrides this to fail it, or to do something before or after it. */
        protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
            super.doExecute(TransportBulkAction.TYPE, request, listener);
        }

        /** The delete, index and bulk requests the deleter sent through this client, in the order they were sent. */
        List<ActionRequest> requests() {
            return List.copyOf(requests);
        }

        /** The tombstones the deleter sent through this client. */
        List<IndexRequest> indexes() {
            return requests().stream().filter(IndexRequest.class::isInstance).map(IndexRequest.class::cast).toList();
        }

        /** The deletes of one document the deleter sent through this client. */
        List<DeleteRequest> deletes() {
            return requests().stream().filter(DeleteRequest.class::isInstance).map(DeleteRequest.class::cast).toList();
        }

        /** The bulk requests the deleter sent through this client. */
        List<BulkRequest> bulks() {
            return requests().stream().filter(BulkRequest.class::isInstance).map(BulkRequest.class::cast).toList();
        }
    }

    /** A deleter that reaches the stream index through {@code client}, scoped the way the stream delete scopes its client. */
    private static SystemIndexStreamDeleter streamDeleter(Client client) {
        return new SystemIndexStreamDeleter(createSystemIndexClient(client, ProjectId.DEFAULT));
    }

    private static SystemIndexStreamDeleter streamDeleter(Client client, int deleteBatchSize) {
        return new SystemIndexStreamDeleter(createSystemIndexClient(client, ProjectId.DEFAULT), deleteBatchSize);
    }

    /** A deleter with its own clock. */
    private static SystemIndexStreamDeleter streamDeleter(Client client, int deleteBatchSize, LongSupplier currentTimeMillis) {
        return new SystemIndexStreamDeleter(createSystemIndexClient(client, ProjectId.DEFAULT), deleteBatchSize, currentTimeMillis);
    }

    private static List<ColumnInfo> columns() {
        return List.of(new ColumnInfoImpl("n", "long", null));
    }

    private static long farFuture() {
        return System.currentTimeMillis() + TimeValue.timeValueHours(1).millis();
    }

    /** A stream id for a task with this number on the node of the test, with a new random key. */
    private StreamId streamId(long taskNumber) {
        return new StreamId(new TaskId(nodeId, taskNumber), UUIDs.randomBase64UUID(random()));
    }

    /** Creates a running stream without rows, with no stored security headers, which means "created with security off". */
    private Writer createStream(StreamId id) {
        return new Writer(id);
    }

    /**
     * Stores one stream through {@link SystemIndexStreamWriter}, as the stream POST does. The writer sends its bulks in the
     * background, so every method here returns only once its bulks are acknowledged and what it stored can be read. That way a
     * test never races the writer.
     */
    private final class Writer {
        final String id;
        private final SystemIndexStreamWriter writer;
        private final AtomicReference<Exception> failure = new AtomicReference<>();
        private final AtomicInteger bulksInFlight = new AtomicInteger();
        long rows = 0;
        int pages = 0;

        private Writer(StreamId streamId) {
            writer = new SystemIndexStreamWriter(
                countingBulks(storeClient()),
                internalCluster().getInstance(EscfBulkService.class, nodeName),
                internalCluster().getInstance(CircuitBreakerService.class, nodeName).getBreaker(CircuitBreaker.REQUEST),
                TransportVersion.current(),
                failure::set
            );
            id = writer.createStarted(streamId, Instant.ofEpochMilli(farFuture()), ZoneOffset.UTC, columns(), Map.of(), List.of());
            awaitStored(() -> assertThat(metadata(id), notNullValue()));
        }

        /** {@code client}, counting the bulks sent through it that are not answered yet. */
        private Client countingBulks(Client client) {
            return new FilterClient(client) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    if (TransportBulkAction.TYPE.equals(action)) {
                        bulksInFlight.incrementAndGet();
                        Releasable release = Releasables.releaseOnce(bulksInFlight::decrementAndGet);
                        try {
                            super.doExecute(action, request, ActionListener.runBefore(listener, release::close));
                        } catch (Throwable t) {
                            release.close();
                            throw t;
                        }
                    } else {
                        super.doExecute(action, request, listener);
                    }
                }
            };
        }

        /** Stores the next page of the stream, numbered from 0 in the order the pages are stored. */
        Writer append(int pageRows) {
            CountDownLatch capacity = new CountDownLatch(1);
            writer.onCapacity(capacity::countDown);
            safeAwait(capacity);
            int seq = pages;
            try (Page page = new Page(TestBlockFactory.getNonBreakingInstance().newConstantLongBlockWith(seq, pageRows))) {
                writer.appendPage(rows, page);
            }
            rows += pageRows;
            pages++;
            awaitStored(() -> assertThat(pageExists(id, seq), is(true)));
            return this;
        }

        Writer complete() {
            writer.markComplete(false, 10);
            return awaitStatus(StreamMetadata.Status.COMPLETE);
        }

        Writer fail(Exception e) {
            writer.markFailed(10, e);
            return awaitStatus(StreamMetadata.Status.FAILED);
        }

        Writer cancel() {
            writer.markCanceled(10);
            return awaitStatus(StreamMetadata.Status.CANCELED);
        }

        private Writer awaitStatus(StreamMetadata.Status status) {
            awaitStored(() -> {
                StreamMetadata stored = metadata(id);
                assertThat(stored, notNullValue());
                assertThat(stored.status(), equalTo(status));
            });
            return this;
        }

        /**
         * Waits until {@code stored} passes and the writer has no bulk in flight. A read may fail while the index is being created,
         * which counts as "not stored yet". A get can see a write on the primary before the replica has it, and the next get can land
         * on the replica, so a write counts as stored only once its bulk is acknowledged. A writer that failed drops its rows, so the
         * wait ends there and the test fails.
         */
        private void awaitStored(Runnable stored) {
            try {
                assertBusy(() -> {
                    if (failure.get() != null) {
                        return;
                    }
                    try {
                        stored.run();
                    } catch (RuntimeException e) {
                        throw new AssertionError("stream [" + id + "] cannot be read yet", e);
                    }
                    assertThat("bulks of stream [" + id + "] not acknowledged yet", bulksInFlight.get(), equalTo(0));
                });
            } catch (Exception e) {
                // assertBusy throws its last AssertionError as is, so what lands here is an interrupt of the wait
                throw new AssertionError("interrupted while waiting for stream [" + id + "]", e);
            }
            if (failure.get() != null) {
                throw new AssertionError("the writer of stream [" + id + "] failed", failure.get());
            }
        }
    }

    /** The client the writer and the checks of a test use to reach the stream index, as the stream POST does. */
    private Client storeClient() {
        return createSystemIndexClient(client(nodeName), ProjectId.DEFAULT);
    }

    /** The stored metadata of a stream, or {@code null} when there is none, which includes that the index does not exist. */
    private StreamMetadata metadata(String id) {
        PlainActionFuture<StreamMetadata> future = new PlainActionFuture<>();
        new SystemIndexStreamReader(storeClient()).getStreamMetadata(id, future);
        try {
            return future.actionGet(SAFE_AWAIT_TIMEOUT);
        } catch (ResourceNotFoundException e) {
            return null;
        }
    }

    private boolean pageExists(String id, int seq) {
        return storeClient().prepareGet(INDEX, pageId(id, seq)).setRouting(id).get().isExists();
    }
}
