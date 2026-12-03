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
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.action.delete.TransportDeleteAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.tasks.TaskId;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Support for the tests of the services behind the stream delete. They run on one node of the cluster, against the real stream system
 * index.
 * <p>
 * The streams of a test are stored by {@link SystemIndexStreamWriter}, the writer of the stream POST, so a delete meets the documents
 * it meets in production. The writer needs batch indexing, so these tests do not run where that is not available.
 */
public abstract class AbstractStreamDeleteIntegTestCase extends AbstractEsqlIntegTestCase {

    /** The node the services under test run on, and the node the stream ids of a test name. */
    protected String nodeName;
    protected String nodeId;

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
     * The client the services under test use: the client of the node, which a test may wrap to see, fail or delay the delete and bulk
     * requests a delete sends to the stream index. It holds no documents, every request it lets through is answered by the real index.
     */
    protected class StreamIndexClient extends FilterClient {

        private final List<ActionRequest> requests = Collections.synchronizedList(new ArrayList<>());

        public StreamIndexClient() {
            super(client(nodeName));
        }

        @Override
        @SuppressWarnings("unchecked") // the response type of the delete action is DeleteResponse, of the bulk action BulkResponse
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (action == TransportDeleteAction.TYPE) {
                requests.add(request);
                onDelete((DeleteRequest) request, (ActionListener<DeleteResponse>) listener);
            } else if (action == TransportBulkAction.TYPE) {
                requests.add(request);
                onBulk((BulkRequest) request, (ActionListener<BulkResponse>) listener);
            } else {
                super.doExecute(action, request, listener);
            }
        }

        /** Sends the delete of one document to the index. A test overrides this to fail it. */
        protected void onDelete(DeleteRequest request, ActionListener<DeleteResponse> listener) {
            super.doExecute(TransportDeleteAction.TYPE, request, listener);
        }

        /** Sends a bulk to the index. A test overrides this to fail it, or to do something before or after it. */
        protected void onBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
            super.doExecute(TransportBulkAction.TYPE, request, listener);
        }

        /** The delete and bulk requests the services sent through this client, in the order they were sent. */
        public List<ActionRequest> requests() {
            return List.copyOf(requests);
        }

        /** The deletes of one document the services sent through this client. */
        public List<DeleteRequest> deletes() {
            return requests().stream().filter(DeleteRequest.class::isInstance).map(DeleteRequest.class::cast).toList();
        }

        /** The bulk requests the services sent through this client. */
        public List<BulkRequest> bulks() {
            return requests().stream().filter(BulkRequest.class::isInstance).map(BulkRequest.class::cast).toList();
        }
    }

    /** A deleter that reaches the stream index through {@code client}, scoped the way the stream delete scopes its client. */
    protected SystemIndexStreamDeleter streamDeleter(Client client) {
        return new SystemIndexStreamDeleter(createSystemIndexClient(client, ProjectId.DEFAULT));
    }

    protected SystemIndexStreamDeleter streamDeleter(Client client, int deleteBatchSize) {
        return new SystemIndexStreamDeleter(createSystemIndexClient(client, ProjectId.DEFAULT), deleteBatchSize);
    }

    protected static List<ColumnInfo> columns() {
        return List.of(new ColumnInfoImpl("n", "long", null));
    }

    protected static long farFuture() {
        return System.currentTimeMillis() + TimeValue.timeValueHours(1).millis();
    }

    /** A stream id for a task with this number on the node of the test, with a new random key. */
    protected StreamId streamId(long taskNumber) {
        return new StreamId(new TaskId(nodeId, taskNumber), UUIDs.randomBase64UUID(random()));
    }

    /** Creates a running stream without rows, with no stored security headers, which means "created with security off". */
    protected Writer createStream(StreamId id) {
        return new Writer(id);
    }

    /**
     * Stores one stream through {@link SystemIndexStreamWriter}, as the stream POST does. The writer sends its bulks in the
     * background, so every method here returns only once what it stored can be read. That way a test never races the writer.
     */
    protected final class Writer {
        final String id;
        private final SystemIndexStreamWriter writer;
        private final AtomicReference<Exception> failure = new AtomicReference<>();
        long rows = 0;
        int pages = 0;

        private Writer(StreamId streamId) {
            writer = new SystemIndexStreamWriter(
                storeClient(),
                internalCluster().getInstance(EscfBulkService.class, nodeName),
                internalCluster().getInstance(CircuitBreakerService.class, nodeName).getBreaker(CircuitBreaker.REQUEST),
                TransportVersion.current(),
                failure::set
            );
            id = writer.createStarted(streamId, Instant.ofEpochMilli(farFuture()), ZoneOffset.UTC, columns(), Map.of(), List.of());
            awaitStored(() -> assertThat(metadata(id), notNullValue()));
        }

        /** Stores the next page of the stream, numbered from 0 as the stream POST numbers them. */
        Writer append(int pageRows) {
            CountDownLatch capacity = new CountDownLatch(1);
            writer.onCapacity(capacity::countDown);
            safeAwait(capacity);
            int seq = pages;
            try (Page page = new Page(TestBlockFactory.getNonBreakingInstance().newConstantLongBlockWith(seq, pageRows))) {
                writer.appendPage(seq, rows, page);
            }
            rows += pageRows;
            pages++;
            awaitStored(() -> assertThat(pageExists(id, seq), is(true)));
            return this;
        }

        /**
         * Counts the next page of the stream without storing it. This is what the stream POST does with "store: overflow" for a
         * page the client took right away: the page has a number and counts in the total, and there is no document for it.
         */
        Writer skip(int pageRows) {
            rows += pageRows;
            pages++;
            return this;
        }

        Writer complete() {
            writer.markComplete(false, 10, pages, rows);
            return awaitStatus(StreamMetadata.Status.COMPLETE);
        }

        Writer fail(Exception e) {
            writer.markFailed(false, 10, e);
            return awaitStatus(StreamMetadata.Status.FAILED);
        }

        Writer cancel() {
            writer.markCanceled();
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
         * Waits until {@code stored} passes. A read may fail while the index is being created, which counts as "not stored yet".
         * A writer that failed drops its rows, so the wait ends there and the test fails.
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
                });
            } catch (Exception e) {
                throw new AssertionError("stream [" + id + "] was not stored", e);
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
    protected StreamMetadata metadata(String id) {
        PlainActionFuture<StreamMetadata> future = new PlainActionFuture<>();
        new SystemIndexMetadataReader(storeClient()).getStreamMetadata(id, future);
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
