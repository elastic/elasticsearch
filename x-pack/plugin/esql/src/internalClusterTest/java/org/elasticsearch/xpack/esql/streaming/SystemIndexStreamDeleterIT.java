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
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.update.TransportUpdateAction;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.action.update.UpdateResponse;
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
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_EXPIRATION_TIME_FIELD;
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
 * {@link SystemIndexStreamDeleter} against the real stream system index: the requests it sends, what they do to the documents of a
 * stream, and what it makes of the answers.
 */
public class SystemIndexStreamDeleterIT extends AbstractEsqlIntegTestCase {

    /** The node the deleter runs on, which the stream ids name too. */
    private String nodeName;
    private String nodeId;

    @BeforeClass
    public static void requireBatchIndexing() {
        assumeTrue("the writer of a stream requires batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    /** The test cluster switches batch indexing off at random, and the writer needs it. */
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

    /** A delete by id, alone and in a bulk, works on what the writer stored in the columnar index, which is not refreshed. */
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
        assertThat("the tombstone goes first", client.requests().get(0), instanceOf(UpdateRequest.class));
        UpdateRequest tombstone = client.updates().get(0);
        assertThat(tombstone.id(), equalTo(id));
        assertThat(tombstone.index(), equalTo(INDEX));
        assertThat(tombstone.routing(), equalTo(id));
        assertThat(
            "a partial update of the expiration only",
            tombstone.doc().sourceAsMap(),
            equalTo(Map.of(STREAM_EXPIRATION_TIME_FIELD, 0))
        );
        assertThat(
            "the shard retries it on a conflict",
            tombstone.retryOnConflict(),
            equalTo(SystemIndexStreamDeleter.TOMBSTONE_RETRIES_ON_CONFLICT)
        );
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

    // The status of the stream

    /** A stream with a final status is no longer written, so it is deleted without {@code force}. */
    public void testStreamWithFinalStatusIsDeletedWithoutForce() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(2);
        switch (randomFrom(StreamMetadata.Status.COMPLETE, StreamMetadata.Status.FAILED, StreamMetadata.Status.CANCELED)) {
            case COMPLETE -> writer.complete();
            case FAILED -> writer.fail(new IllegalStateException("the query failed"));
            case CANCELED -> writer.cancel();
            default -> throw new AssertionError("not a final status");
        }

        assertThat(safeAwait(l -> streamDeleter(new StreamIndexClient()).delete(writer.id, false, l)), is(true));

        assertThat(metadata(writer.id), nullValue());
    }

    /** Without {@code force} a running stream is rejected with a 409 and left as it was. */
    public void testRunningStreamIsRejectedWhenNotForced() {
        String id = createStream(streamId(randomNonNegativeLong())).append(2).id;
        StreamMetadata running = metadata(id);
        assertThat(running.status(), equalTo(StreamMetadata.Status.RUNNING));
        StreamIndexClient client = new StreamIndexClient();

        ElasticsearchStatusException e = safeAwaitFailure(
            ElasticsearchStatusException.class,
            Boolean.class,
            l -> streamDeleter(client).delete(running.streamId(), false, l)
        );

        assertThat(e.status(), equalTo(RestStatus.CONFLICT));
        assertThat(e.getMessage(), equalTo("stream [" + id + "] is still running"));
        assertThat(client.requests(), hasSize(0));
        assertThat(metadata(id).status(), equalTo(StreamMetadata.Status.RUNNING));
        assertThat(pageExists(id, 0), is(true));
    }

    public void testDeleteOfTombstonedRunningStreamWithoutForceIsFalse() {
        String id = createStream(streamId(randomNonNegativeLong())).append(2).id;
        StreamMetadata running = metadata(id);
        assertThat(safeAwait(l -> streamDeleter(new StreamIndexClient()).delete(running.streamId(), true, l)), is(true));
        StreamMetadata tombstoned = metadata(id);
        StreamIndexClient client = new StreamIndexClient();

        assertThat(safeAwait(l -> streamDeleter(client).delete(running.streamId(), false, l)), is(false));

        assertThat(client.requests(), hasSize(0));
        assertThat(metadata(id), equalTo(tombstoned));
    }

    /** With {@code force} a running stream is only tombstoned: it has no number of pages, so its pages stay. */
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

        assertThat(safeAwait(l -> streamDeleter(client).delete(running.streamId(), true, l)), is(true));

        StreamMetadata tombstoned = metadata(id);
        assertThat(tombstoned, equalTo(running.withExpiration(tombstoned.expiration())));
        assertThat("the stream has expired", tombstoned.expiration().toEpochMilli(), lessThan(System.currentTimeMillis()));
        assertThat(client.updates(), hasSize(1));
        assertThat(client.bulks(), hasSize(0));
        assertThat(client.deletes(), hasSize(0));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(true));
        }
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
        // the clock of the deleter may be off: the tombstone does not depend on it
        long now = System.currentTimeMillis() + randomLongBetween(-600_000, 600_000);
        StreamIndexClient failingBulks = failingBulks();

        safeAwaitFailure(Boolean.class, l -> streamDeleter(failingBulks, 100, () -> now).delete(before.streamId(), false, l));

        StreamMetadata after = metadata(id);
        assertThat(after, equalTo(before.withExpiration(Instant.EPOCH)));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(true));
        }
    }

    public void testDeleteOfExpiredStreamDeletesNothing() {
        int pages = randomIntBetween(0, 3);
        String id = completedStream(pages);
        StreamMetadata stored = metadata(id);
        long expiration = stored.expiration().toEpochMilli();
        StreamIndexClient client = new StreamIndexClient();

        long afterExpiration = expiration + randomLongBetween(1, 1_000_000);
        assertThat(safeAwait(l -> streamDeleter(client, 100, () -> afterExpiration).delete(stored.streamId(), false, l)), is(false));

        assertThat(client.requests(), hasSize(0));
        assertThat(metadata(id), equalTo(stored));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(true));
        }
    }

    public void testStreamThatExpiresRightNowIsStillDeleted() {
        String id = completedStream(1);
        StreamMetadata stored = metadata(id);
        long now = stored.expiration().toEpochMilli();
        StreamIndexClient failingBulks = failingBulks();

        safeAwaitFailure(Boolean.class, l -> streamDeleter(failingBulks, 100, () -> now).delete(stored.streamId(), false, l));

        assertThat(failingBulks.updates(), hasSize(1));
        assertThat(metadata(id).expiration(), equalTo(Instant.EPOCH));
    }

    public void testTombstoneFailureDeletesNothing() {
        int pages = randomIntBetween(1, 5);
        String id = completedStream(pages);
        StreamMetadata before = metadata(id);
        // a conflict that outlasts the retries of the shard is passed on too
        Exception failure = randomBoolean()
            ? new EsRejectedExecutionException("simulated rejection of the tombstone")
            : new VersionConflictEngineException(new ShardId(INDEX, "_na_", 0), id, "simulated conflict");
        StreamIndexClient failing = new StreamIndexClient() {
            @Override
            protected void onUpdate(UpdateRequest request, ActionListener<UpdateResponse> listener) {
                listener.onFailure(failure);
            }
        };

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(failing).delete(before.streamId(), randomBoolean(), l));

        assertThat(e, sameInstance(failure));
        assertThat("the deleter does not retry the tombstone", failing.updates(), hasSize(1));
        assertThat(failing.bulks(), hasSize(0));
        assertThat(failing.deletes(), hasSize(0));
        assertThat("the stream is as it was", metadata(id), equalTo(before));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(true));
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

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(client).delete(valid.streamId(), randomBoolean(), l));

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

    public void testDeleteThatLosesTheRaceToAnotherDeleteDoesNotRecreateTheStream() {
        int pages = randomIntBetween(1, 5);
        String id = completedStream(pages);
        StreamMetadata stored = metadata(id);
        AtomicReference<Runnable> heldTombstone = new AtomicReference<>();
        StreamIndexClient holding = new StreamIndexClient() {
            @Override
            protected void onUpdate(UpdateRequest request, ActionListener<UpdateResponse> listener) {
                heldTombstone.set(() -> super.onUpdate(request, listener));
            }
        };
        PlainActionFuture<Boolean> slow = new PlainActionFuture<>();
        streamDeleter(holding).delete(stored.streamId(), false, slow);
        assertTrue("the tombstone is held", waitUntil(() -> heldTombstone.get() != null));

        assertThat("the other delete finishes the stream", delete(streamDeleter(new StreamIndexClient()), stored), is(true));
        assertThat(metadata(id), nullValue());
        heldTombstone.get().run();

        assertThat(slow.actionGet(SAFE_AWAIT_TIMEOUT), is(false));
        assertThat(holding.bulks(), hasSize(0));
        assertThat(holding.deletes(), hasSize(0));
        assertThat(metadata(id), nullValue());
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(false));
        }
    }

    public void testDeleteThatLosesTheRaceToAnotherTombstoneDeletesNothing() {
        int pages = randomIntBetween(1, 5);
        String id = completedStream(pages);
        StreamMetadata stored = metadata(id);
        AtomicReference<Runnable> heldTombstone = new AtomicReference<>();
        StreamIndexClient holding = new StreamIndexClient() {
            @Override
            protected void onUpdate(UpdateRequest request, ActionListener<UpdateResponse> listener) {
                heldTombstone.set(() -> super.onUpdate(request, listener));
            }
        };
        PlainActionFuture<Boolean> slow = new PlainActionFuture<>();
        streamDeleter(holding).delete(stored.streamId(), false, slow);
        assertTrue("the tombstone is held", waitUntil(() -> heldTombstone.get() != null));

        safeAwaitFailure(Boolean.class, l -> streamDeleter(failingBulks()).delete(stored.streamId(), false, l));
        StreamMetadata tombstoned = metadata(id);
        assertThat(tombstoned, equalTo(stored.withExpiration(Instant.EPOCH)));
        heldTombstone.get().run();

        assertThat(slow.actionGet(SAFE_AWAIT_TIMEOUT), is(false));
        assertThat(holding.bulks(), hasSize(0));
        assertThat(holding.deletes(), hasSize(0));
        assertThat(metadata(id), equalTo(tombstoned));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(true));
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

    public void testFinalStatusStoredBetweenTheReadAndTheTombstoneIsNotOverwritten() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(2).append(2);
        String id = writer.id;
        StreamMetadata running = metadata(id);
        AtomicReference<Runnable> heldTombstone = new AtomicReference<>();
        StreamIndexClient holdingTheTombstone = new StreamIndexClient() {
            @Override
            protected void onUpdate(UpdateRequest request, ActionListener<UpdateResponse> listener) {
                heldTombstone.set(() -> super.onUpdate(request, listener));
            }
        };
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        streamDeleter(holdingTheTombstone).delete(running.streamId(), true, result);
        assertTrue("the tombstone is held", waitUntil(() -> heldTombstone.get() != null));
        writer.complete();

        heldTombstone.get().run();

        assertThat(result.actionGet(SAFE_AWAIT_TIMEOUT), is(true));
        assertThat("one tombstone, without another read", holdingTheTombstone.updates(), hasSize(1));
        assertThat(pageDeletes(holdingTheTombstone), equalTo(2));
        assertThat("the pages are deleted, which only a stream with its number of pages does", metadata(id), nullValue());
        assertThat(pageExists(id, 0), is(false));
        assertThat(pageExists(id, 1), is(false));
    }

    public void testMetadataRemovedByAnotherCleanupBeforeTheLastRequestStillAnswersTrue() {
        String id = completedStream(randomIntBetween(0, 3));
        StreamMetadata stored = metadata(id);
        AtomicReference<Runnable> heldMetadataDelete = new AtomicReference<>();
        StreamIndexClient holding = new StreamIndexClient() {
            @Override
            protected void onDelete(DeleteRequest request, ActionListener<DeleteResponse> listener) {
                heldMetadataDelete.set(() -> super.onDelete(request, listener));
            }
        };
        PlainActionFuture<Boolean> slow = new PlainActionFuture<>();
        streamDeleter(holding).delete(stored.streamId(), false, slow);
        assertTrue("the metadata delete is held", waitUntil(() -> heldMetadataDelete.get() != null));

        storeClient().delete(new DeleteRequest(INDEX).id(id).routing(id)).actionGet();
        heldMetadataDelete.get().run();

        assertThat(slow.actionGet(SAFE_AWAIT_TIMEOUT), is(true));
        assertThat(metadata(id), nullValue());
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

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(failing).delete(id, randomBoolean(), l));

        assertThat(e, sameInstance(failure));
        StreamMetadata stored = metadata(id);
        assertThat("the metadata document is still there", stored, notNullValue());
        assertThat(stored.expiration().toEpochMilli(), lessThan(System.currentTimeMillis()));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(false));
        }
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

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(failingPages, batchSize).delete(id, randomBoolean(), l));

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
        assertThat("the stream is kept, tombstoned, for the reaper", metadata(id), notNullValue());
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

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(failingBulk, batchSize).delete(id, randomBoolean(), l));

        assertThat(
            e.getMessage(),
            equalTo("failed to delete the pages [" + firstFailedPage + "] to [" + lastFailedPage + "] of stream [" + id + "]")
        );
        assertThat(e.getCause(), sameInstance(bulkFailure));
        assertThat(e.getSuppressed(), emptyArray());
        assertThat("the stream is kept, tombstoned, for the reaper", metadata(id), notNullValue());
        assertThat("the metadata is deleted only when all pages are", failingBulk.deletes(), hasSize(0));
        assertThat("no bulk after the one that failed", failingBulk.bulks(), hasSize(failedBulk + 1));
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(id, seq), is(seq >= firstFailedPage));
        }
    }

    /** A failed delete has the status of its cause, not a 500, whether the cause fails a page or the whole bulk. */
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

        Exception e = safeAwaitFailure(Boolean.class, l -> streamDeleter(failing, batchSize).delete(id, randomBoolean(), l));

        assertThat(ExceptionsHelper.status(e), equalTo(expected));
    }

    // Helpers

    /** Deletes a stream that has a final status, for which {@code force} makes no difference. */
    private boolean delete(SystemIndexStreamDeleter deleter, StreamMetadata metadata) {
        return safeAwait(l -> deleter.delete(metadata.streamId(), randomBoolean(), l));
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

    private StreamIndexClient failingBulks() {
        return new StreamIndexClient() {
            @Override
            protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
            }
        };
    }

    /** The client of the node, recording the update, delete and bulk requests of the deleter. A test may fail or hold them. */
    private class StreamIndexClient extends FilterClient {

        private final List<ActionRequest> requests = Collections.synchronizedList(new ArrayList<>());

        StreamIndexClient() {
            super(client(nodeName));
        }

        @Override
        @SuppressWarnings("unchecked") // each action is matched by its type, which fixes the type of its response
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (action == TransportUpdateAction.TYPE) {
                requests.add(request);
                onUpdate((UpdateRequest) request, (ActionListener<UpdateResponse>) listener);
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

        /** Sends the tombstone to the index. */
        protected void onUpdate(UpdateRequest request, ActionListener<UpdateResponse> listener) {
            super.doExecute(TransportUpdateAction.TYPE, request, listener);
        }

        /** Sends the delete of one document to the index. */
        protected void onDelete(DeleteRequest request, ActionListener<DeleteResponse> listener) {
            super.doExecute(TransportDeleteAction.TYPE, request, listener);
        }

        /** Sends a bulk to the index. */
        protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
            super.doExecute(TransportBulkAction.TYPE, request, listener);
        }

        /** The requests the deleter sent, in order. */
        List<ActionRequest> requests() {
            return List.copyOf(requests);
        }

        List<UpdateRequest> updates() {
            return requests().stream().filter(UpdateRequest.class::isInstance).map(UpdateRequest.class::cast).toList();
        }

        List<DeleteRequest> deletes() {
            return requests().stream().filter(DeleteRequest.class::isInstance).map(DeleteRequest.class::cast).toList();
        }

        List<BulkRequest> bulks() {
            return requests().stream().filter(BulkRequest.class::isInstance).map(BulkRequest.class::cast).toList();
        }
    }

    /** A deleter whose client is scoped the way the stream delete scopes it. */
    private static SystemIndexStreamDeleter streamDeleter(Client client) {
        return new SystemIndexStreamDeleter(createSystemIndexClient(client, ProjectId.DEFAULT));
    }

    private static SystemIndexStreamDeleter streamDeleter(Client client, int deleteBatchSize) {
        return new SystemIndexStreamDeleter(createSystemIndexClient(client, ProjectId.DEFAULT), deleteBatchSize);
    }

    private static SystemIndexStreamDeleter streamDeleter(Client client, int deleteBatchSize, LongSupplier currentTimeMillis) {
        return new SystemIndexStreamDeleter(createSystemIndexClient(client, ProjectId.DEFAULT), deleteBatchSize, currentTimeMillis);
    }

    private static List<ColumnInfo> columns() {
        return List.of(new ColumnInfoImpl("n", "long", null));
    }

    private static long farFuture() {
        return System.currentTimeMillis() + TimeValue.timeValueHours(1).millis();
    }

    /** A stream id for a task on the node of the test. */
    private StreamId streamId(long taskNumber) {
        return new StreamId(new TaskId(nodeId, taskNumber), UUIDs.randomBase64UUID(random()));
    }

    /** A running stream without rows and without security headers. */
    private Writer createStream(StreamId id) {
        return new Writer(id);
    }

    /**
     * Stores one stream through {@link SystemIndexStreamWriter}, as the stream POST does. Every method returns only once the bulks of
     * the writer are acknowledged, so a test never races the writer.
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

        /** Stores the next page of the stream. */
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
            // the writer is finished once the update with the final status is acknowledged: every copy has it and is refreshed
            safeAwait((ActionListener<Void> l) -> writer.onFinished(l));
            StreamMetadata stored = metadata(id);
            assertThat(stored, notNullValue());
            assertThat(stored.status(), equalTo(status));
            return this;
        }

        /**
         * Waits until {@code stored} passes and the writer has no bulk in flight: a get can see a write on the primary before the
         * replica has it, so a write counts as stored only once its bulk is acknowledged. Fails if the writer failed.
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

    /** The client of the writer and of the checks of a test, scoped as the stream POST scopes it. */
    private Client storeClient() {
        return createSystemIndexClient(client(nodeName), ProjectId.DEFAULT);
    }

    /** The stored metadata of a stream, or {@code null} if there is none or no index. */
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
