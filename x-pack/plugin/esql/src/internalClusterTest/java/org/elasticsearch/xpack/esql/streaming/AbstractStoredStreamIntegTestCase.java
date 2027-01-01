/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/** Stores streams in the real stream system index through {@link SystemIndexStreamWriter}, as the stream POST does. */
public abstract class AbstractStoredStreamIntegTestCase extends AbstractEsqlIntegTestCase {

    /** The node the test runs on, which the stream ids name too. */
    protected String nodeName;
    protected String nodeId;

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
    public void stopMaintenanceServicesUnlessNeeded() {
        if (needsMaintenanceServices() == false) {
            stopMaintenanceServices();
        }
    }

    protected boolean needsMaintenanceServices() {
        return false;
    }

    /** Stops the reaper that each node runs. It would remove streams while a test still looks at them. */
    public static void stopMaintenanceServices() {
        if (EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled()) {
            internalCluster().getDataNodeInstances(StreamResultsMaintenanceService.class).forEach(StreamResultsMaintenanceService::stop);
        }
    }

    @Before
    public void chooseNode() {
        nodeName = randomFrom(internalCluster().getNodeNames());
        nodeId = internalCluster().getInstance(ClusterService.class, nodeName).localNode().getId();
    }

    /** A completed stream with this many pages. */
    protected String completedStream(int pages) {
        Writer writer = createStream(streamId(randomNonNegativeLong()));
        for (int p = 0; p < pages; p++) {
            writer.append(randomIntBetween(1, 10));
        }
        return writer.complete().id;
    }

    protected static List<ColumnInfo> columns() {
        return List.of(new ColumnInfoImpl("n", "long", null));
    }

    protected static long farFuture() {
        return System.currentTimeMillis() + TimeValue.timeValueHours(1).millis();
    }

    /** A stream id for a task on the node of the test. */
    protected StreamId streamId(long taskNumber) {
        return new StreamId(new TaskId(nodeId, taskNumber), UUIDs.randomBase64UUID(random()));
    }

    /** A running stream without rows and without security headers. */
    protected Writer createStream(StreamId id) {
        return new Writer(id);
    }

    /**
     * Stores one stream through {@link SystemIndexStreamWriter}, as the stream POST does. Every method returns only once the bulks of
     * the writer are acknowledged, so a test never races the writer.
     */
    protected final class Writer {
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

    /** Stores a new expiration for a stream, the way a delete stores its tombstone. */
    protected void setExpiration(String id, long expirationMillis) {
        try {
            storeClient().update(
                new UpdateRequest(INDEX, id).routing(id)
                    .doc(StreamMetadataDocument.expirationUpdate(Instant.ofEpochMilli(expirationMillis)))
            ).actionGet(SAFE_AWAIT_TIMEOUT);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    /** The documents stored for a stream, metadata and pages, as a search sees them after a refresh. */
    protected long storedDocuments(String id) {
        indicesAdmin().prepareRefresh(INDEX).get();
        var response = storeClient().prepareSearch(INDEX)
            .setRouting(id)
            .setQuery(QueryBuilders.termQuery(EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD, id))
            .setSize(0)
            .setTrackTotalHits(true)
            .get();
        try {
            return response.getHits().getTotalHits().value();
        } finally {
            response.decRef();
        }
    }

    /** The client of the writer and of the checks of a test, scoped as the stream POST scopes it. */
    protected Client storeClient() {
        return createSystemIndexClient(client(nodeName), ProjectId.DEFAULT);
    }

    /** The stored metadata of a stream, or {@code null} if there is none or no index. */
    protected StreamMetadata metadata(String id) {
        PlainActionFuture<StreamMetadata> future = new PlainActionFuture<>();
        new SystemIndexStreamReader(storeClient()).getStreamMetadata(id, future);
        try {
            return future.actionGet(SAFE_AWAIT_TIMEOUT);
        } catch (ResourceNotFoundException e) {
            return null;
        }
    }

    protected boolean pageExists(String id, int seq) {
        return storeClient().prepareGet(INDEX, pageId(id, seq)).setRouting(id).get().isExists();
    }
}
