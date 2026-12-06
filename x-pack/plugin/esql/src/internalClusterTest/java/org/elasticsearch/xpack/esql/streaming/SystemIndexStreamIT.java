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
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.tasks.TaskId;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;

public class SystemIndexStreamIT extends AbstractEsqlIntegTestCase {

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
                int positions = randomIntBetween(1, 5);
                pages[i] = new TestPage(i + 1, rows, positions);
                rows += positions;
            }
            var complete = new CountDownLatch(1);
            appendPages(writer, pages, 0, rows, complete);
            safeAwait(complete);

            assertMetadata(
                streamId,
                StreamMetadata.started(streamId, taskId, expiration, zoneId, columns, headers, warnings)
                    .complete(false, 10, pages.length, rows)
            );
            assertPages(streamId, pages, version);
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
        writer.markComplete(false, 10, 0, 0);
        awaitCapacity(writer);

        writer.markFailed(false, 20, new RuntimeException("test"));
        writer.markCanceled();
        try (Page page = new Page(TestBlockFactory.getNonBreakingInstance().newConstantIntBlockWith(1, 3))) {
            writer.appendPage(1, 0, page);
        }
        awaitCapacity(writer);

        assertMetadata(
            streamId,
            StreamMetadata.started(streamId, taskId, expiration, zoneId, columns, headers, warnings).complete(false, 10, 0, 0)
        );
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
        writer.markCanceled();
        awaitCapacity(writer);

        assertMetadata(streamId, StreamMetadata.started(streamId, taskId, expiration, zoneId, columns, headers, warnings).canceled());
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

    public void testFindMissingStreamWhenIndexDoesNotExist() {
        assertThat(findVersionedMetadata(randomIdentifier()), nullValue());
    }

    public void testFindMissingStreamWhenIndexExists() throws Exception {
        var writer = newWriter(TransportVersion.current());
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        ZoneId zoneId = randomZone();
        String storedStreamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, List.of(), Map.of(), List.of());
        awaitCapacity(writer);
        assertMetadata(storedStreamId, StreamMetadata.started(storedStreamId, taskId, expiration, zoneId, List.of(), Map.of(), List.of()));

        assertThat(findVersionedMetadata(randomIdentifier()), nullValue());
    }

    public void testFindStreamGivesTheVersionOfTheDocument() throws Exception {
        var writer = newWriter(TransportVersion.current());
        TaskId taskId = new TaskId(randomIdentifier(), randomNonNegativeLong());
        Instant expiration = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600));
        List<ColumnInfo> columns = List.of(new ColumnInfoImpl("value", "integer", null));
        ZoneId zoneId = randomZone();
        String streamId = writer.createStarted(StreamId.newStreamId(taskId), expiration, zoneId, columns, Map.of(), List.of());
        awaitCapacity(writer);
        StreamMetadata started = StreamMetadata.started(streamId, taskId, expiration, zoneId, columns, Map.of(), List.of());
        assertMetadata(streamId, started);

        SystemIndexStreamReader.VersionedStreamMetadata first = findVersionedMetadata(streamId);
        assertThat(first.metadata(), equalTo(started));
        assertVersionOfTheStoredDocument(streamId, first);

        // the writer stores pages, which take sequence numbers of the shard, and then rewrites the metadata with its final status
        TestPage[] pages = new TestPage[randomIntBetween(1, 5)];
        try {
            long rows = 0;
            for (int i = 0; i < pages.length; i++) {
                int positions = randomIntBetween(1, 5);
                pages[i] = new TestPage(i + 1, rows, positions);
                rows += positions;
            }
            var complete = new CountDownLatch(1);
            appendPages(writer, pages, 0, rows, complete);
            safeAwait(complete);

            StreamMetadata completed = started.complete(false, 10, pages.length, rows);
            assertMetadata(streamId, completed);
            SystemIndexStreamReader.VersionedStreamMetadata last = findVersionedMetadata(streamId);
            assertThat(last.metadata(), equalTo(completed));
            assertVersionOfTheStoredDocument(streamId, last);
            assertThat(last.seqNo(), greaterThan(first.seqNo()));
            // the shard has had the same primary all along
            assertThat(last.primaryTerm(), equalTo(first.primaryTerm()));

            // a write conditional on the version read before the rewrite fails, and one on the current version replaces the document
            expectThrows(VersionConflictEngineException.class, () -> replaceIfVersionIs(completed, first));
            assertThat(replaceIfVersionIs(completed, last).getResult(), equalTo(DocWriteResponse.Result.UPDATED));
        } finally {
            Releasables.close(pages);
        }
    }

    private void assertVersionOfTheStoredDocument(String streamId, SystemIndexStreamReader.VersionedStreamMetadata found) {
        GetResponse get = client().prepareGet(INDEX, streamId).setRouting(streamId).get();
        assertThat(found.seqNo(), equalTo(get.getSeqNo()));
        assertThat(found.primaryTerm(), equalTo(get.getPrimaryTerm()));
    }

    private DocWriteResponse replaceIfVersionIs(StreamMetadata metadata, SystemIndexStreamReader.VersionedStreamMetadata version)
        throws IOException {
        return client().index(
            StreamMetadataDocument.indexRequest(metadata).setIfSeqNo(version.seqNo()).setIfPrimaryTerm(version.primaryTerm())
        ).actionGet();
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
        var writer = newWriter(client(), TransportVersion.current(), failure::onResponse);
        writer.createStarted(
            StreamId.newStreamId(new TaskId(randomIdentifier(), randomNonNegativeLong())),
            Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600)),
            randomZone(),
            List.of(),
            Map.of(),
            List.of()
        );
        try (Page page = new Page(TestBlockFactory.getNonBreakingInstance().newConstantIntBlockWith(1, 3))) {
            writer.appendPage(1, 0, page);
            writer.appendPage(1, 0, page); // storing the same page twice is causing a conflict on non-metadata document
        }

        assertThat(safeGet(failure).getMessage(), containsString("failed to store stream results"));
        awaitCapacity(writer);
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

    private SystemIndexStreamReader.VersionedStreamMetadata findVersionedMetadata(String streamId) {
        var reader = new SystemIndexStreamReader(createSystemIndexClient(client(), ProjectId.DEFAULT));
        PlainActionFuture<SystemIndexStreamReader.VersionedStreamMetadata> future = new PlainActionFuture<>();
        reader.findVersionedStreamMetadata(streamId, future);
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

    private static void appendPages(SystemIndexStreamWriter writer, TestPage[] pages, int index, long rows, CountDownLatch complete) {
        writer.onCapacity(() -> {
            var p = pages[index];
            writer.appendPage(p.seq(), p.offset(), p.page);
            if (index + 1 < pages.length) {
                appendPages(writer, pages, index + 1, rows, complete);
            } else {
                writer.markComplete(false, 10, pages.length, rows);
                writer.onCapacity(complete::countDown);
            }
        });
    }

    private void assertPages(String streamId, TestPage[] specs, TransportVersion version) throws IOException {
        Client systemIndexClient = createSystemIndexClient(client(), ProjectId.DEFAULT);
        systemIndexClient.admin().indices().prepareRefresh(INDEX).get();
        PlainActionFuture<TransportReadStreamPagesAction.Response> future = new PlainActionFuture<>();
        new SystemIndexStreamReader(systemIndexClient).getStreamPages(
            TransportReadStreamPagesAction.Request.fromSeq(streamId, specs[0].seq()),
            future.delegateFailure((l, response) -> {
                response.incRef();
                l.onResponse(response);
            })
        );
        var response = future.actionGet();
        try {
            assertThat(response.pages().size(), equalTo(specs.length));
            for (int i = 0; i < specs.length; i++) {
                PageDocument page = response.pages().get(i);
                assertThat(page.seq(), equalTo(specs[i].seq()));
                assertThat(page.offset(), equalTo(specs[i].offset()));
                assertThat(page.size(), equalTo(specs[i].size()));
                assertThat(page.version(), equalTo(version));
                try (var actual = page.asPage(TestBlockFactory.getNonBreakingInstance())) {
                    assertThat(actual, equalTo(specs[i].page()));
                }
            }
        } finally {
            response.decRef();
        }
    }
}
