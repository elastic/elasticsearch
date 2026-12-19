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
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.replication.TransportReplicationAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesActionRequestTests.fromSeq;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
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

    public void testOnFinishedWaitsForBulksInFlightAfterAFailedRow() throws Exception {
        PlainActionFuture<Exception> failure = new PlainActionFuture<>();
        var writer = newWriter(client(), TransportVersion.current(), failure::onResponse);
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        // the final status fails to serialize, after the started metadata was sent
        List<ColumnInfo> columns = List.of(new ColumnInfo() {
            private final AtomicInteger calls = new AtomicInteger();

            @Override
            public XContentBuilder toXContent(XContentBuilder builder, ToXContent.Params params) throws IOException {
                if (calls.incrementAndGet() > 1) {
                    throw new IllegalStateException("simulated serialization failure");
                }
                return new ColumnInfoImpl("value", "integer", null).toXContent(builder, params);
            }

            @Override
            public String name() {
                return "value";
            }

            @Override
            public String outputType() {
                return "integer";
            }

            @Override
            public void writeTo(StreamOutput out) {
                throw new UnsupportedOperationException();
            }
        });

        HeldWrites held = holdTheNextWriteToTheStreamIndex("[p]");
        var finished = new SubscribableListener<Void>();
        String streamId;
        try {
            streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, randomZone(), columns, Map.of(), List.of());
            assertBusy(() -> { assertThat("the bulk of the started metadata is held", held.size(), equalTo(1)); });
            writer.onFinished(finished);
            writer.markComplete(false, 10);
            assertThat(safeGet(failure).getMessage(), containsString("simulated serialization failure"));
            assertFalse("the bulk of the started metadata is still in flight", finished.isDone());
        } finally {
            held.release();
        }
        assertThat(safeAwaitFailure(Void.class, finished::addListener), instanceOf(IllegalStateException.class));
        // the started metadata was stored before the writer reported it writes nothing more
        assertThat(readMetadata(streamId).status(), equalTo(StreamMetadata.Status.RUNNING));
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
        var response = readPages(streamId, specs[0].seq());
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
        Client systemIndexClient = createSystemIndexClient(client(), ProjectId.DEFAULT);
        PlainActionFuture<TransportReadStreamPagesAction.Response> future = new PlainActionFuture<>();
        new SystemIndexStreamReader(systemIndexClient).getStreamPages(fromSeq(streamId, fromSeq), future.delegateFailure((l, response) -> {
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
}
