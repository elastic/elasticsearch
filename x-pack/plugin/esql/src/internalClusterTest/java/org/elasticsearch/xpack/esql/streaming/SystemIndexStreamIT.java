/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.action.support.ActionFilterChain;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.replication.TransportReplicationAction;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.RunOnce;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.AlwaysReferencedIndexedByShardId;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.DocumentMissingException;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction.PageDocument;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesActionRequestTests.DEFAULT_MAX_BATCH_BYTES;
import static org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesActionRequestTests.DEFAULT_MAX_BATCH_ROWS;
import static org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesActionRequestTests.fromSeq;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_EXPIRATION_TIME_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class SystemIndexStreamIT extends AbstractEsqlIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        plugins.add(MetadataWrites.class);
        return plugins;
    }

    @BeforeClass
    public static void requireBatchIndexing() {
        assumeTrue("requires batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    @Before
    public void enableBatchIndexing() {
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
    }

    @After
    public void resetBatchIndexing() {
        updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).clearAllRules();
        }
    }

    public void testStartAppendPagesAndComplete() throws Exception {
        TransportVersion version = TransportVersion.current();
        var writer = newWriter(version);
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        List<ColumnInfo> columns = List.of(new ColumnInfoImpl("value", "integer", null));
        Map<String, String> headers = Map.of(randomIdentifier(), randomIdentifier());
        List<String> warnings = List.of(randomAlphaOfLengthBetween(5, 30));
        ZoneId zoneId = randomZone();

        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, columns, headers, warnings);
        var capacity = new CountDownLatch(1);
        writer.onCapacity(capacity::countDown);
        safeAwait(capacity);

        TestPage[] pages = new TestPage[randomIntBetween(16, 32)];
        try {
            long rows = 0;
            for (int i = 0; i < pages.length; i++) {
                int size = randomIntBetween(1, 5);
                pages[i] = new TestPage(i, rows, size);
                rows += size;
            }
            var complete = new CountDownLatch(1);
            appendPages(writer, pages, 0, complete);
            safeAwait(complete);

            assertMetadata(
                streamId,
                StreamMetadata.started(streamId, taskId, expiration, zoneId, columns, headers, warnings)
                    .complete(false, 10, pages.length, rows)
            );
            assertBusy(() -> assertPagesRead(streamId, pages, version, true));
        } finally {
            Releasables.close(pages);
        }
    }

    public void testReadPagesOfIncompleteStream() throws Exception {
        TransportVersion version = TransportVersion.current();
        var writer = newWriter(version);
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        List<ColumnInfo> columns = List.of(new ColumnInfoImpl("value", "integer", null));
        Map<String, String> headers = Map.of(randomIdentifier(), randomIdentifier());
        List<String> warnings = List.of(randomAlphaOfLengthBetween(5, 30));
        ZoneId zoneId = randomZone();

        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, columns, headers, warnings);
        awaitCapacity(writer);

        TestPage[] pages = new TestPage[randomIntBetween(1, 8)];
        try {
            long rows = 0;
            for (int i = 0; i < pages.length; i++) {
                int size = randomIntBetween(1, 5);
                pages[i] = new TestPage(i, rows, size);
                rows += size;
                writer.appendPage(pages[i].offset(), pages[i].page());
                awaitCapacity(writer);
            }

            assertMetadata(streamId, StreamMetadata.started(streamId, taskId, expiration, zoneId, columns, headers, warnings));
            // the index is not refreshed while the stream runs, so the reads have to make the pages visible: only a read that finds
            // nothing refreshes, so advance from the last seen page like a client would instead of expecting one read to see them all
            assertBusy(() -> assertAllPagesRead(streamId, pages, version));
        } finally {
            Releasables.close(pages);
        }
    }

    public void testFinalStatusIsNotOverwritten() throws Exception {
        var writer = newWriter(TransportVersion.current());
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        List<ColumnInfo> columns = List.of(new ColumnInfoImpl("value", "integer", null));
        Map<String, String> headers = Map.of(randomIdentifier(), randomIdentifier());
        List<String> warnings = List.of(randomAlphaOfLengthBetween(5, 30));
        ZoneId zoneId = randomZone();

        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, columns, headers, warnings);
        awaitCapacity(writer);
        writer.markComplete(false, 10);
        awaitCapacity(writer);

        writer.markFailed(20, new RuntimeException("test"));
        writer.markCanceled(20);
        try (Page page = new Page(TestBlockFactory.getNonBreakingInstance().newConstantIntBlockWith(1, 3))) {
            writer.appendPage(0, page);
        }
        awaitCapacity(writer);

        assertMetadata(
            streamId,
            StreamMetadata.started(streamId, taskId, expiration, zoneId, columns, headers, warnings).complete(false, 10, 0, 0)
        );
        assertFalse(client().prepareGet(INDEX, pageId(streamId, 0)).setRouting(streamId).get().isExists());
    }

    public void testPagesAppendedAfterFinalStatusAreIgnored() throws Exception {
        var writer = newWriter(TransportVersion.current());
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        List<ColumnInfo> columns = List.of(new ColumnInfoImpl("value", "integer", null));
        Map<String, String> headers = Map.of(randomIdentifier(), randomIdentifier());
        List<String> warnings = List.of(randomAlphaOfLengthBetween(5, 30));
        ZoneId zoneId = randomZone();

        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, columns, headers, warnings);
        awaitCapacity(writer);
        int storedRows = randomIntBetween(1, 5);
        int storedPages = 1;
        try (Page page = new Page(TestBlockFactory.getNonBreakingInstance().newConstantIntBlockWith(0, storedRows))) {
            writer.appendPage(0, page);
        }
        long took = randomNegativeLong();
        writer.markCanceled(took);
        try (Page page = new Page(TestBlockFactory.getNonBreakingInstance().newConstantIntBlockWith(1, randomIntBetween(1, 5)))) {
            writer.appendPage(storedRows, page);
        }
        awaitCapacity(writer);

        assertMetadata(
            streamId,
            StreamMetadata.started(streamId, taskId, expiration, zoneId, columns, headers, warnings).canceled(took, storedPages, storedRows)
        );
        assertTrue(client().prepareGet(INDEX, pageId(streamId, 0)).setRouting(streamId).get().isExists());
        assertFalse(client().prepareGet(INDEX, pageId(streamId, 1)).setRouting(streamId).get().isExists());
    }

    public void testFinalStatusIsWrittenWithoutWaitingForCapacity() throws Exception {
        var writer = newWriter(TransportVersion.current());
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        List<ColumnInfo> columns = List.of(new ColumnInfoImpl("value", "integer", null));
        Map<String, String> headers = Map.of(randomIdentifier(), randomIdentifier());
        List<String> warnings = List.of(randomAlphaOfLengthBetween(5, 30));
        ZoneId zoneId = randomZone();

        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, columns, headers, warnings);
        writer.markCanceled(7);
        awaitCapacity(writer);

        assertMetadata(
            streamId,
            StreamMetadata.started(streamId, taskId, expiration, zoneId, columns, headers, warnings).canceled(7, 0, 0)
        );
    }

    public void testReadMissingStream() {
        String streamId = randomIdentifier();

        expectThrows(ResourceNotFoundException.class, equalTo(streamId), () -> readMetadata(streamId));
    }

    public void testReadMissingStreamWhenIndexExists() throws Exception {
        var writer = newWriter(TransportVersion.current());
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        ZoneId zoneId = randomZone();
        String storedStreamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, List.of(), Map.of(), List.of());
        awaitCapacity(writer);
        assertMetadata(storedStreamId, StreamMetadata.started(storedStreamId, taskId, expiration, zoneId, List.of(), Map.of(), List.of()));
        String streamId = randomIdentifier();

        expectThrows(ResourceNotFoundException.class, equalTo(streamId), () -> readMetadata(streamId));
    }

    private SystemIndexStreamWriter newWriter(TransportVersion transportVersion) {
        return newWriter(client(), transportVersion, failure -> { throw new AssertionError("unexpected failure", failure); });
    }

    private SystemIndexStreamWriter newWriter(Client client, TransportVersion transportVersion, Consumer<Exception> onFailure) {
        return new SystemIndexStreamWriter(
            createSystemIndexClient(client, ProjectId.DEFAULT),
            internalCluster().getInstance(EscfBulkService.class),
            internalCluster().getInstance(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST),
            transportVersion,
            onFailure
        );
    }

    public void testFailedItemFailsTheWriter() {
        PlainActionFuture<Exception> failure = new PlainActionFuture<>();
        var streamId = StreamId.newStreamId(new TaskId(randomIdentifier(), randomNonNegativeLong()));
        var expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        var first = newWriter(client(), TransportVersion.current(), failure::onResponse);
        var second = newWriter(client(), TransportVersion.current(), failure::onResponse);
        try (Page page = new Page(TestBlockFactory.getNonBreakingInstance().newConstantIntBlockWith(1, 3))) {
            first.createStarted(streamId, expiration, randomZone(), List.of(), Map.of(), List.of());
            first.appendPage(0, page);
            awaitCapacity(first);

            second.createStarted(streamId, expiration, randomZone(), List.of(), Map.of(), List.of());
            second.appendPage(0, page);
        }

        assertThat(safeGet(failure).getMessage(), containsString("failed to store stream results"));
        awaitCapacity(first);
        awaitCapacity(second);
    }

    public void testFailedBulkFailsTheWriter() {
        Client failingClient = new FilterClient(client()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                listener.onFailure(new RuntimeException("simulated"));
            }
        };
        PlainActionFuture<Exception> failure = new PlainActionFuture<>();
        var writer = newWriter(failingClient, TransportVersion.current(), failure::onResponse);
        writer.createStarted(
            StreamId.newStreamId(new TaskId(randomIdentifier(), randomNonNegativeLong())),
            Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600)),
            randomZone(),
            List.of(),
            Map.of(),
            List.of()
        );

        assertThat(safeGet(failure), instanceOf(RuntimeException.class));
        awaitCapacity(writer);
        // a failed writer writes nothing more, so onFinished fails
        assertThat(safeAwaitFailure(Void.class, writer::onFinished), instanceOf(RuntimeException.class));
    }

    public void testOnFinishedIsCalledWhenTheFinalStatusIsStored() throws Exception {
        var writer = newWriter(TransportVersion.current());
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        ZoneId zoneId = randomZone();
        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, List.of(), Map.of(), List.of());
        awaitCapacity(writer);

        var finished = new SubscribableListener<Void>();
        writer.onFinished(finished);
        assertFalse("the stream has no final status yet", finished.isDone());

        StreamMetadata started = StreamMetadata.started(streamId, taskId, expiration, zoneId, List.of(), Map.of(), List.of());
        StreamMetadata expected;
        switch (randomFrom(StreamMetadata.Status.COMPLETE, StreamMetadata.Status.FAILED, StreamMetadata.Status.CANCELED)) {
            case COMPLETE -> {
                writer.markComplete(false, 10);
                expected = started.complete(false, 10, 0, 0);
            }
            case FAILED -> {
                RuntimeException failure = new RuntimeException("test");
                writer.markFailed(10, failure);
                expected = started.failed(10, 0, 0, failure);
            }
            case CANCELED -> {
                writer.markCanceled(10);
                expected = started.canceled(10, 0, 0);
            }
            default -> throw new AssertionError();
        }
        safeAwait(finished);
        // Called after the bulk was acknowledged, so the final status is on every copy.
        assertMetadata(streamId, expected);

        // A late listener is called at once.
        var late = new SubscribableListener<Void>();
        writer.onFinished(late);
        assertTrue(late.isDone());
    }

    public void testOnFinishedWaitsForTheReplica() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        var writer = newWriter(TransportVersion.current());
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        ZoneId zoneId = randomZone();
        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, List.of(), Map.of(), List.of());
        StreamMetadata started = StreamMetadata.started(streamId, taskId, expiration, zoneId, List.of(), Map.of(), List.of());
        assertMetadata(streamId, started);
        // A read can be answered by the primary before the replica has the started metadata. Wait for both copies, so the hold below
        // takes the final status and not the started metadata.
        assertBusy(() -> assertThat(statusOnEachCopy(streamId), contains(StreamMetadata.Status.RUNNING, StreamMetadata.Status.RUNNING)));

        HeldWrites held = holdTheNextReplicaWriteToTheStreamIndex();
        var finished = new SubscribableListener<Void>();
        writer.onFinished(finished);
        try {
            writer.markComplete(false, 10);
            assertBusy(() -> { assertThat("the replica write of the final status is held", held.size(), equalTo(1)); });
            assertThat(
                "the primary has the final status and the replica does not",
                statusOnEachCopy(streamId),
                containsInAnyOrder(StreamMetadata.Status.COMPLETE, StreamMetadata.Status.RUNNING)
            );
            assertFalse("the replica does not have the final status yet", finished.isDone());
        } finally {
            held.release();
        }
        safeAwait(finished);
        assertThat(statusOnEachCopy(streamId), contains(StreamMetadata.Status.COMPLETE, StreamMetadata.Status.COMPLETE));
    }

    public void testOnFinishedWaitsForTheReplicaWhenTheFinalStatusIsSentAgain() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        // sends the update of the final status and drops its response, as a lost connection does, and keeps the second attempt
        AtomicReference<Runnable> sendAgain = new AtomicReference<>();
        Client losingTheFirstResponse = new FilterClient(client()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof UpdateRequest && sendAgain.compareAndSet(null, () -> super.doExecute(action, request, listener))) {
                    super.doExecute(action, request, ActionListener.noop());
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
        var writer = newWriter(losingTheFirstResponse, TransportVersion.current(), failure -> {
            throw new AssertionError("unexpected failure", failure);
        });
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        ZoneId zoneId = randomZone();
        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, List.of(), Map.of(), List.of());
        assertMetadata(streamId, StreamMetadata.started(streamId, taskId, expiration, zoneId, List.of(), Map.of(), List.of()));
        // wait for both copies, so the hold below takes the final status and not the started metadata
        assertBusy(() -> assertThat(statusOnEachCopy(streamId), contains(StreamMetadata.Status.RUNNING, StreamMetadata.Status.RUNNING)));

        HeldWrites held = holdTheNextReplicaWriteToTheStreamIndex();
        var finished = new SubscribableListener<Void>();
        writer.onFinished(finished);
        try {
            writer.markComplete(false, 10);
            assertBusy(() -> { assertThat("the replica write of the first attempt is held", held.size(), equalTo(1)); });
            sendAgain.get().run();
            safeAwait(finished);
            assertThat(statusOnEachCopy(streamId), contains(StreamMetadata.Status.COMPLETE, StreamMetadata.Status.COMPLETE));
        } finally {
            held.release();
        }
    }

    public void testOnFinishedWaitsForBulksInFlightAfterAFailedRow() throws Exception {
        PlainActionFuture<Exception> failure = new PlainActionFuture<>();
        // counts the updates of the final status, which are sent after markComplete returns: reading the status right after it
        // would not see one that is still on its way
        AtomicInteger finalStatusUpdates = new AtomicInteger();
        Client countingUpdates = new FilterClient(client()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof UpdateRequest) {
                    finalStatusUpdates.incrementAndGet();
                }
                super.doExecute(action, request, listener);
            }
        };
        var writer = newWriter(countingUpdates, TransportVersion.current(), failure::onResponse);
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        List<ColumnInfo> columns = List.of(new ColumnInfoImpl("value", "integer", null));

        HeldWrites held = holdTheNextWriteToTheStreamIndex("[p]");
        var finished = new SubscribableListener<Void>();
        String streamId;
        // a page that fails to serialize, after the started metadata was sent: documents without origins cannot leave their node
        BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();
        try (
            Page unserializable = new Page(
                new DocVector(
                    AlwaysReferencedIndexedByShardId.INSTANCE,
                    blockFactory.newConstantIntVector(0, 1),
                    blockFactory.newConstantIntVector(0, 1),
                    blockFactory.newConstantIntVector(0, 1),
                    DocVector.config()
                ).asBlock()
            )
        ) {
            streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, randomZone(), columns, Map.of(), List.of());
            assertBusy(() -> { assertThat("the bulk of the started metadata is held", held.size(), equalTo(1)); });
            writer.onFinished(finished);
            writer.appendPage(0, unserializable);
            assertThat(safeGet(failure).getMessage(), containsString("DocVector has no origins"));
            assertFalse("the bulk of the started metadata is still in flight", finished.isDone());
        } finally {
            held.release();
        }
        assertThat(safeAwaitFailure(Void.class, finished::addListener), instanceOf(IllegalStateException.class));
        // the started metadata was stored before the writer reported it writes nothing more
        assertThat(readMetadata(streamId).status(), equalTo(StreamMetadata.Status.RUNNING));
        // a writer that failed stores no final status
        writer.markComplete(false, 10);
        assertThat("a failed writer sends no final status", finalStatusUpdates.get(), equalTo(0));
        assertThat(readMetadata(streamId).status(), equalTo(StreamMetadata.Status.RUNNING));
    }

    public void testFinalStatusKeepsAnExpirationChangedWhileRunning() throws Exception {
        var writer = newWriter(TransportVersion.current());
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        List<ColumnInfo> columns = List.of(new ColumnInfoImpl("value", "integer", null));
        Map<String, String> headers = Map.of(randomIdentifier(), randomIdentifier());
        List<String> warnings = List.of(randomAlphaOfLengthBetween(5, 30));
        ZoneId zoneId = randomZone();

        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, columns, headers, warnings);
        StreamMetadata started = StreamMetadata.started(streamId, taskId, expiration, zoneId, columns, headers, warnings);
        assertMetadata(streamId, started);

        Instant newExpiration = expiration.plusSeconds(randomIntBetween(1, 3600));
        client().update(
            new UpdateRequest(INDEX, streamId).routing(streamId)
                .doc(Map.of(STREAM_EXPIRATION_TIME_FIELD, newExpiration.toEpochMilli()), XContentType.JSON)
        ).actionGet(TEST_REQUEST_TIMEOUT);
        assertThat(readMetadata(streamId), equalTo(started.withExpiration(newExpiration)));

        int rows = randomIntBetween(1, 5);
        try (Page page = new Page(TestBlockFactory.getNonBreakingInstance().newConstantIntBlockWith(1, rows))) {
            writer.appendPage(0, page);
        }
        var finished = new SubscribableListener<Void>();
        writer.onFinished(finished);
        StreamMetadata expected;
        switch (randomFrom(StreamMetadata.Status.COMPLETE, StreamMetadata.Status.FAILED, StreamMetadata.Status.CANCELED)) {
            case COMPLETE -> {
                writer.markComplete(false, 10);
                expected = started.complete(false, 10, 1, rows);
            }
            case FAILED -> {
                RuntimeException failure = new RuntimeException("test");
                writer.markFailed(10, failure);
                expected = started.failed(10, 1, rows, failure);
            }
            case CANCELED -> {
                writer.markCanceled(10);
                expected = started.canceled(10, 1, rows);
            }
            default -> throw new AssertionError();
        }
        safeAwait(finished);

        assertThat(readMetadata(streamId), equalTo(expected.withExpiration(newExpiration)));
    }

    public void testFinalStatusIsStoredWhileOtherUpdatesConflictWithIt() throws Exception {
        var writer = newWriter(TransportVersion.current());
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        ZoneId zoneId = randomZone();
        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, List.of(), Map.of(), List.of());
        StreamMetadata started = StreamMetadata.started(streamId, taskId, expiration, zoneId, List.of(), Map.of(), List.of());
        assertMetadata(streamId, started);

        // The update reads the document and then writes it on the condition that it has not changed. Each write of the final status
        // waits here for an update of the expiration time, as a read with keep_alive does, so the condition fails: no timing involved.
        int conflicts = SystemIndexStreamWriter.FINAL_STATUS_RETRIES_ON_CONFLICT;
        AtomicInteger finalStatusWrites = new AtomicInteger();
        AtomicLong lastExpiration = new AtomicLong(expiration.toEpochMilli());
        MetadataWrites.intercept = (write, proceed) -> {
            if (streamId.equals(write.id()) == false
                || StreamMetadata.Status.COMPLETE.name().equals(write.sourceAsMap().get(STREAM_STATUS)) == false
                || finalStatusWrites.incrementAndGet() > conflicts) {
                proceed.run();
                return;
            }
            client().update(
                new UpdateRequest(INDEX, streamId).routing(streamId)
                    .doc(Map.of(STREAM_EXPIRATION_TIME_FIELD, lastExpiration.incrementAndGet()), XContentType.JSON),
                ActionListener.running(proceed)
            );
        };
        try {
            writer.markComplete(false, 10);
            // newWriter fails the test if the writer reports a failure
            safeAwait((ActionListener<Void> l) -> writer.onFinished(l));
        } finally {
            MetadataWrites.intercept = null;
        }

        assertThat("every write but the last one conflicted", finalStatusWrites.get(), equalTo(conflicts + 1));
        assertThat(
            readMetadata(streamId),
            equalTo(started.complete(false, 10, 0, 0).withExpiration(Instant.ofEpochMilli(expiration.toEpochMilli() + conflicts)))
        );
    }

    public void testFinalStatusDoesNotRecreateDeletedMetadata() throws Exception {
        var writer = newWriter(TransportVersion.current());
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        ZoneId zoneId = randomZone();
        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, List.of(), Map.of(), List.of());
        assertMetadata(streamId, StreamMetadata.started(streamId, taskId, expiration, zoneId, List.of(), Map.of(), List.of()));

        assertThat(
            client().prepareDelete(INDEX, streamId).setRouting(streamId).get(TEST_REQUEST_TIMEOUT).getResult(),
            equalTo(DocWriteResponse.Result.DELETED)
        );

        var finished = new SubscribableListener<Void>();
        writer.onFinished(finished);
        switch (randomFrom(StreamMetadata.Status.COMPLETE, StreamMetadata.Status.FAILED, StreamMetadata.Status.CANCELED)) {
            case COMPLETE -> writer.markComplete(false, 10);
            case FAILED -> writer.markFailed(10, new RuntimeException("test"));
            case CANCELED -> writer.markCanceled(10);
            default -> throw new AssertionError();
        }
        // newWriter fails the test if the writer reports a failure
        safeAwait(finished);

        assertFalse(client().prepareGet(INDEX, streamId).setRouting(streamId).get(TEST_REQUEST_TIMEOUT).isExists());
        expectThrows(ResourceNotFoundException.class, equalTo(streamId), () -> readMetadata(streamId));
    }

    public void testALateFinalStatusDoesNotRecreateDeletedMetadata() throws Exception {
        // sends the update of the final status and keeps a second attempt, as a lost connection leads to. The writer gets the
        // response of the second attempt, and the test the failure of the first one.
        AtomicReference<Runnable> sendAgain = new AtomicReference<>();
        PlainActionFuture<Exception> firstAttempt = new PlainActionFuture<>();
        Client sendingTwice = new FilterClient(client()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof UpdateRequest && sendAgain.compareAndSet(null, () -> super.doExecute(action, request, listener))) {
                    super.doExecute(
                        action,
                        request,
                        ActionListener.wrap(
                            response -> firstAttempt.onFailure(new IllegalStateException("the late attempt stored the final status")),
                            firstAttempt::onResponse
                        )
                    );
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
        var writer = newWriter(
            sendingTwice,
            TransportVersion.current(),
            failure -> { throw new AssertionError("unexpected failure", failure); }
        );
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        ZoneId zoneId = randomZone();
        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, List.of(), Map.of(), List.of());
        StreamMetadata started = StreamMetadata.started(streamId, taskId, expiration, zoneId, List.of(), Map.of(), List.of());
        assertMetadata(streamId, started);

        // holds the write of the first attempt, after it read the metadata, and lets the later ones go
        PlainActionFuture<Runnable> heldWrite = new PlainActionFuture<>();
        AtomicInteger finalStatusWrites = new AtomicInteger();
        AtomicBoolean cleanedUp = new AtomicBoolean();
        MetadataWrites.intercept = (write, proceed) -> {
            if (streamId.equals(write.id())
                && StreamMetadata.Status.COMPLETE.name().equals(write.sourceAsMap().get(STREAM_STATUS))
                && finalStatusWrites.incrementAndGet() == 1) {
                Runnable once = new RunOnce(proceed);
                heldWrite.onResponse(once);
                // a write that gets here after the cleanup is not left parked
                if (cleanedUp.get()) {
                    once.run();
                }
            } else {
                proceed.run();
            }
        };
        try {
            writer.markComplete(false, 10);
            Runnable releaseTheFirstWrite = safeGet(heldWrite);

            sendAgain.get().run();
            safeAwait((ActionListener<Void> l) -> writer.onFinished(l));
            assertThat(readMetadata(streamId), equalTo(started.complete(false, 10, 0, 0)));

            assertThat(
                client().prepareDelete(INDEX, streamId).setRouting(streamId).get(TEST_REQUEST_TIMEOUT).getResult(),
                equalTo(DocWriteResponse.Result.DELETED)
            );

            releaseTheFirstWrite.run();
            assertThat(ExceptionsHelper.unwrapCause(safeGet(firstAttempt)), instanceOf(DocumentMissingException.class));
        } finally {
            MetadataWrites.intercept = null;
            // a test that fails above must not leave the write parked
            cleanedUp.set(true);
            if (heldWrite.isDone()) {
                safeGet(heldWrite).run();
            }
        }

        assertFalse(client().prepareGet(INDEX, streamId).setRouting(streamId).get(TEST_REQUEST_TIMEOUT).isExists());
        expectThrows(ResourceNotFoundException.class, equalTo(streamId), () -> readMetadata(streamId));
    }

    public void testAFinalStatusThatCannotBeStoredFailsTheWriter() throws Exception {
        // fails the update of the final status and lets everything else through, the bulks of the writer included
        Client failingUpdates = new FilterClient(client()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof UpdateRequest) {
                    listener.onFailure(new RuntimeException("simulated"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
        List<Exception> failures = Collections.synchronizedList(new ArrayList<>());
        var writer = newWriter(failingUpdates, TransportVersion.current(), failures::add);
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        ZoneId zoneId = randomZone();
        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, List.of(), Map.of(), List.of());
        StreamMetadata started = StreamMetadata.started(streamId, taskId, expiration, zoneId, List.of(), Map.of(), List.of());
        assertMetadata(streamId, started);

        writer.markComplete(false, 10);

        Exception failure = safeAwaitFailure(Void.class, writer::onFinished);
        assertThat(failure, instanceOf(RuntimeException.class));
        assertThat(failure.getMessage(), equalTo("simulated"));
        assertThat("the failure is reported once", failures, contains(failure));
        // a writer that is done never holds back whatever waits for capacity
        awaitCapacity(writer);
        assertThat(readMetadata(streamId), equalTo(started));
    }

    public void testNoFinalStatusIsStoredWhenABulkFailsAfterTheStreamEnded() {
        AtomicInteger finalStatusUpdates = new AtomicInteger();
        PlainActionFuture<Runnable> heldBulk = new PlainActionFuture<>();
        // holds the bulk of the started metadata, so the test fails it after the stream ended, and counts the updates of the final status
        Client holdingTheBulk = new FilterClient(client()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof UpdateRequest) {
                    finalStatusUpdates.incrementAndGet();
                    super.doExecute(action, request, listener);
                } else if (request instanceof BulkRequest) {
                    heldBulk.onResponse(() -> listener.onFailure(new RuntimeException("simulated")));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
        List<Exception> failures = Collections.synchronizedList(new ArrayList<>());
        PlainActionFuture<Exception> reported = new PlainActionFuture<>();
        var writer = newWriter(holdingTheBulk, TransportVersion.current(), e -> {
            failures.add(e);
            reported.onResponse(e);
        });
        writer.createStarted(
            StreamId.newStreamId(new TaskId(randomIdentifier(), randomNonNegativeLong())),
            Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600)),
            randomZone(),
            List.of(),
            Map.of(),
            List.of()
        );
        Runnable failTheBulk = safeGet(heldBulk);

        var finished = new SubscribableListener<Void>();
        writer.onFinished(finished);
        writer.markComplete(false, 10);
        assertFalse("the bulk of the started metadata is still in flight", finished.isDone());

        failTheBulk.run();
        Exception failure = safeAwaitFailure(Void.class, finished::addListener);
        assertThat(failure.getMessage(), equalTo("simulated"));
        assertThat(safeGet(reported), equalTo(failure));
        assertThat("the failure is reported once", failures, contains(failure));
        assertThat("a failed writer sends no final status", finalStatusUpdates.get(), equalTo(0));
    }

    public void testPagesCanBeSearchedOnceTheWriterIsFinished() throws Exception {
        TransportVersion version = TransportVersion.current();
        var writer = newWriter(version);
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, randomZone(), List.of(), Map.of(), List.of());
        awaitCapacity(writer);

        TestPage[] pages = new TestPage[randomIntBetween(2, 8)];
        try {
            long rows = 0;
            for (int i = 0; i < pages.length; i++) {
                int size = randomIntBetween(1, 5);
                pages[i] = new TestPage(i, rows, size);
                rows += size;
            }
            var complete = new CountDownLatch(1);
            appendPages(writer, pages, 0, complete);
            safeAwait(complete);
            safeAwait((ActionListener<Void> l) -> writer.onFinished(l));

            // one read that does not refresh the shard itself, so the pages are only there because the writer refreshed it
            assertPagesRead(
                TransportReadStreamPagesAction.Request.fromSeq(
                    streamId,
                    0,
                    DEFAULT_MAX_BATCH_ROWS,
                    DEFAULT_MAX_BATCH_BYTES,
                    TimeValue.ZERO,
                    false
                ),
                pages,
                version,
                true
            );
        } finally {
            Releasables.close(pages);
        }
    }

    private HeldWrites holdTheNextReplicaWriteToTheStreamIndex() {
        return holdTheNextWriteToTheStreamIndex("[r]");
    }

    private HeldWrites holdTheNextWriteToTheStreamIndex(String phase) {
        HeldWrites held = new HeldWrites();
        AtomicBoolean taken = new AtomicBoolean();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + phase, (handler, request, channel, task) -> {
                    boolean toTheStreamIndex = request instanceof TransportReplicationAction.ConcreteShardRequest<?> concrete
                        && concrete.getRequest() instanceof BulkShardRequest bulk
                        && bulk.index().startsWith(INDEX);
                    if (toTheStreamIndex && taken.compareAndSet(false, true)) {
                        // a write that arrives after release() runs at once, so a late request is not left parked
                        held.holdOrRun(() -> handler.messageReceived(request, channel, task));
                    } else {
                        handler.messageReceived(request, channel, task);
                    }
                });
        }
        return held;
    }

    /**
     * Writes held back by a transport rule. {@link #release} stops holding and runs what was held, outside the lock, so a request
     * that reaches the handler after the cleanup started still runs instead of being parked for good.
     */
    private static final class HeldWrites {
        private final List<CheckedRunnable<Exception>> writes = new ArrayList<>();
        private boolean holding = true;

        void holdOrRun(CheckedRunnable<Exception> write) throws Exception {
            synchronized (this) {
                if (holding) {
                    writes.add(write);
                    return;
                }
            }
            write.run();
        }

        synchronized int size() {
            return writes.size();
        }

        void release() throws Exception {
            List<CheckedRunnable<Exception>> toRun;
            synchronized (this) {
                holding = false;
                toRun = List.copyOf(writes);
                writes.clear();
            }
            for (CheckedRunnable<Exception> write : toRun) {
                write.run();
            }
        }
    }

    private List<StreamMetadata.Status> statusOnEachCopy(String streamId) throws IOException {
        List<StreamMetadata.Status> statuses = new ArrayList<>();
        for (String name : internalCluster().getNodeNames()) {
            String node = internalCluster().getInstance(ClusterService.class, name).localNode().getId();
            GetResponse response;
            try {
                response = client().prepareGet(INDEX, streamId).setRouting(streamId).setPreference("_only_nodes:" + node).get();
            } catch (NoShardAvailableActionException | IllegalArgumentException e) {
                // the node has no copy of the shard
                continue;
            }
            // null when the copy does not have the stream yet
            statuses.add(response.isExists() ? StreamMetadataDocument.fromSource(response.getSourceAsMap()).status() : null);
        }
        return statuses;
    }

    private void assertMetadata(String streamId, StreamMetadata expected) throws Exception {
        assertBusy(() -> assertTrue(indexExists(INDEX)));
        ensureGreen(INDEX);
        assertBusy(() -> {
            try {
                assertThat(readMetadata(streamId), equalTo(expected));
            } catch (ResourceNotFoundException e) {
                throw new AssertionError("stream [" + streamId + "] is not stored yet", e);
            }
        });
    }

    private StreamMetadata readMetadata(String streamId) {
        var reader = new SystemIndexStreamReader(createSystemIndexClient(client(), ProjectId.DEFAULT));
        PlainActionFuture<StreamMetadata> future = new PlainActionFuture<>();
        reader.getStreamMetadata(streamId, future);
        return future.actionGet();
    }

    private static void awaitCapacity(SystemIndexStreamWriter writer) {
        var capacity = new CountDownLatch(1);
        writer.onCapacity(capacity::countDown);
        safeAwait(capacity);
    }

    private record TestPage(int seq, long offset, int size, Page page) implements Releasable {
        private TestPage(int seq, long offset, int size) {
            this(seq, offset, size, new Page(TestBlockFactory.getNonBreakingInstance().newConstantIntBlockWith(seq, size)));
        }

        @Override
        public void close() {
            page.close();
        }
    }

    private static void appendPages(SystemIndexStreamWriter writer, TestPage[] pages, int index, CountDownLatch complete) {
        writer.onCapacity(() -> {
            var p = pages[index];
            writer.appendPage(p.offset(), p.page);
            if (index + 1 < pages.length) {
                appendPages(writer, pages, index + 1, complete);
            } else {
                writer.markComplete(false, 10);
                writer.onCapacity(complete::countDown);
            }
        });
    }

    private void assertPagesRead(String streamId, TestPage[] specs, TransportVersion version, boolean resultEnded) throws IOException {
        assertPagesRead(fromSeq(streamId, specs[0].seq()), specs, version, resultEnded);
    }

    private void assertPagesRead(
        TransportReadStreamPagesAction.Request request,
        TestPage[] specs,
        TransportVersion version,
        boolean resultEnded
    ) throws IOException {
        var response = readPages(request);
        try {
            assertThat(response.pages().size(), equalTo(specs.length));
            for (int i = 0; i < specs.length; i++) {
                assertPage(response.pages().get(i), specs[i], version);
            }
            assertThat(response.resultEnded(), equalTo(resultEnded));
        } finally {
            response.decRef();
        }
    }

    private void assertAllPagesRead(String streamId, TestPage[] specs, TransportVersion version) throws IOException {
        int seq = 0;
        while (seq < specs.length) {
            var response = readPages(streamId, seq);
            try {
                assertFalse("no page from [" + seq + "] is visible", response.pages().isEmpty());
                for (PageDocument page : response.pages()) {
                    assertPage(page, specs[seq++], version);
                }
                assertFalse(response.resultEnded());
            } finally {
                response.decRef();
            }
        }
    }

    private TransportReadStreamPagesAction.Response readPages(String streamId, int fromSeq) {
        return readPages(fromSeq(streamId, fromSeq));
    }

    private TransportReadStreamPagesAction.Response readPages(TransportReadStreamPagesAction.Request request) {
        Client systemIndexClient = createSystemIndexClient(client(), ProjectId.DEFAULT);
        PlainActionFuture<TransportReadStreamPagesAction.Response> future = new PlainActionFuture<>();
        new SystemIndexStreamReader(systemIndexClient).getStreamPages(request, future.delegateFailure((l, response) -> {
            response.incRef();
            l.onResponse(response);
        }));
        return future.actionGet();
    }

    private static void assertPage(PageDocument page, TestPage spec, TransportVersion version) throws IOException {
        assertThat(page.seq(), equalTo(spec.seq()));
        assertThat(page.offset(), equalTo(spec.offset()));
        assertThat(page.size(), equalTo(spec.size()));
        assertThat(page.version(), equalTo(version));
        try (var actual = page.asPage(TestBlockFactory.getNonBreakingInstance())) {
            assertThat(actual, equalTo(spec.page()));
        }
    }

    /**
     * Lets a test step in on the node of the primary, between the read and the write of an update of the stream index: an update reads
     * the document and then sends its write as a bulk of one request that holds the sequence number it read. Doing something to the
     * document before letting the write go makes the update conflict.
     */
    public static class MetadataWrites extends Plugin implements ActionPlugin {
        @FunctionalInterface
        interface Intercept {
            /**
             * @param proceed sends the write
             */
            void write(IndexRequest write, Runnable proceed);
        }

        /** Called for each write of an update of the stream index while set. */
        static volatile Intercept intercept;

        @Override
        public Collection<ActionFilter> getActionFilters() {
            return List.of(new ActionFilter() {
                @Override
                public int order() {
                    return 0;
                }

                @Override
                public <Request extends ActionRequest, Response extends ActionResponse> void apply(
                    Task task,
                    String action,
                    Request request,
                    ActionListener<Response> listener,
                    ActionFilterChain<Request, Response> chain
                ) {
                    Runnable proceed = () -> chain.proceed(task, action, request, listener);
                    Intercept current = intercept;
                    if (current != null
                        && request instanceof BulkRequest bulk
                        && bulk.requests().size() == 1
                        && bulk.requests().getFirst() instanceof IndexRequest write
                        && INDEX.equals(write.index())
                        && write.ifSeqNo() != SequenceNumbers.UNASSIGNED_SEQ_NO) {
                        current.write(write, proceed);
                    } else {
                        proceed.run();
                    }
                }
            });
        }
    }
}
