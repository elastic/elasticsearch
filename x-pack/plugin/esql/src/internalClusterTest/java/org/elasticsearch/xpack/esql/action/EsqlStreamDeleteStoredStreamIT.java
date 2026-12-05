/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.replication.TransportReplicationAction;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.EsqlStreamTestUtils;
import org.elasticsearch.xpack.esql.EsqlStreamTestUtils.StreamOutcome;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.test.ESIntegTestCase.Scope.TEST;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Cancels the stream task of a {@code POST /_query/stream} that stores its results while the task is still running, and checks what
 * happens to the writer of the stored stream. This is the cancel step of deleting a running stream; deleting the stored documents is not
 * tested here.
 * <p>
 * The task is cancelled with the task manager and not with {@code CancelStreamTaskService}, so a {@code CANCELED} status in the index was
 * stored by the writer. A runtime field that blocks the query after its first page keeps the task running, see
 * {@link AbstractPausableIntegTestCase}.
 */
@ESIntegTestCase.ClusterScope(scope = TEST, numDataNodes = 1, numClientNodes = 0)
public class EsqlStreamDeleteStoredStreamIT extends AbstractPausableIntegTestCase {

    @BeforeClass
    public static void disableForReleaseBuilds() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
    }

    private ExecutorService executor;
    /** Where the stream id is queued when the first row of the POST arrives. */
    private final ArrayBlockingQueue<String> streamIds = new ArrayBlockingQueue<>(1);
    /** The shard bulk requests to the stream index that are held back, each as the call that lets it go on. */
    private final List<CheckedRunnable<Exception>> held = new ArrayList<>();
    private final AtomicBoolean holding = new AtomicBoolean();

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    @Before
    public void startExecutor() {
        executor = Executors.newSingleThreadExecutor();
    }

    @Before
    public void enableBatchIndexing() {
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
    }

    @After
    public void cleanUp() throws Exception {
        // unblocks the query and the writer if a test failed before it did
        scriptPermits.release(numberOfDocs());
        releaseHeldBulks();
        updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).clearAllRules();
        }
        try {
            assertBusy(() -> assertThat(streamTasks(), empty()));
            scriptPermits.drainPermits();
        } catch (Exception | AssertionError e) {
            logger.warn("failed to wait for the stream task to end after releasing script permits", e);
        }
        scriptWaits.drainPermits();
        terminate(executor);
    }

    private List<TaskInfo> streamTasks() {
        return client().admin().cluster().prepareListTasks().setActions(EsqlStreamQueryAction.NAME).get().getTasks();
    }

    public void testWriterIsCancelledWithTheStreamTask() throws Exception {
        Future<StreamOutcome> response = startStoringStream(randomFrom("all", "overflow"), null);
        StreamId streamId = awaitStreamId();
        EsqlStreamQueryRequestTask task = awaitBlockedStreamTask(streamId);

        cancelAndAwaitEnd(task);

        assertBusy(() -> assertThat(status(streamId), equalTo("CANCELED")));
        List<Integer> seqs = storedPageSeqs(streamId);
        assertThat("the writer stopped storing pages when the task was cancelled", seqs.size(), lessThan(totalPages()));
        assertNoPageMissing(seqs);
        assertEndedByTheCancellation(response.get(30, TimeUnit.SECONDS), streamId);
    }

    public void testWriterStillStoresItsFinalStatusAfterTheStreamTaskHasEnded() throws Exception {
        holdBulksToTheStreamIndexAfterTheFirst();
        Future<StreamOutcome> response = startStoringStream(randomFrom("all", "overflow"), null);
        StreamId streamId = awaitStreamId();
        EsqlStreamQueryRequestTask task = awaitBlockedStreamTask(streamId);
        assertBusy(() -> assertThat("the metadata of the started stream is stored", status(streamId), equalTo("RUNNING")));

        cancelAndAwaitEnd(task);

        assertThat("the task has ended", taskManagerOf(streamId).getTask(task.getId()), nullValue());
        // the writer was cancelled with the task: it has sent the bulk request that holds its final status, which is not answered
        assertBusy(() -> {
            synchronized (held) {
                assertThat("the writer has sent its final bulk request", held.size(), greaterThan(0));
            }
        });
        assertThat("the final status is not stored yet", status(streamId), equalTo("RUNNING"));

        releaseHeldBulks();

        assertBusy(() -> assertThat(status(streamId), equalTo("CANCELED")));
        assertEndedByTheCancellation(response.get(30, TimeUnit.SECONDS), streamId);
    }

    public void testWriterIsCancelledWithTheStreamTaskAfterTheResponseEndedAtTheLimit() throws Exception {
        int maxRows = between(1, pageSize() - 1);
        Future<StreamOutcome> response = startStoringStream(randomFrom("all", "overflow"), maxRows);
        StreamId streamId = awaitStreamId();
        EsqlStreamQueryRequestTask task = awaitBlockedStreamTask(streamId);
        assertEndedAtTheLimit(response.get(30, TimeUnit.SECONDS), streamId, maxRows);

        cancelAndAwaitEnd(task);

        assertBusy(() -> assertThat(status(streamId), equalTo("CANCELED")));
        List<Integer> seqs = storedPageSeqs(streamId);
        assertThat("the rest of the result was not stored", seqs.size(), lessThan(totalPages()));
        assertNoPageMissing(seqs);
    }

    // ---- helpers ----

    /**
     * The POST ended with the cancellation: a 200 that carries the stream id and the rows sent before it, and whose last line is the error
     * of the cancelled task, with the offset to continue from.
     */
    private void assertEndedByTheCancellation(StreamOutcome outcome, StreamId streamId) {
        assertThat(outcome.transportFailure(), nullValue());
        assertThat("the stream started before it was cancelled", outcome.httpStatus(), equalTo(200));
        assertThat(((Map<?, ?>) outcome.lines().getFirst()).get(STREAM_ID_FIELD), equalTo(streamId.encoded()));
        assertThat(outcome.terminal(), equalTo(EsqlStreamTestUtils.Terminal.ERROR));
        assertThat(outcome.errorType(), equalTo("task_cancelled_exception"));
        assertThat("the first page was sent", outcome.rowCount(), greaterThanOrEqualTo((long) pageSize()));
        assertThat("the query was stopped before it was done", outcome.rowCount(), lessThan((long) numberOfDocs()));
        assertThat(outcome.terminalLine().get("next_offset"), equalTo((int) outcome.rowCount()));
    }

    /** The POST ended at {@code max_rows}: a 200 with the stream id and {@code maxRows} rows, and a last line that is not complete. */
    private void assertEndedAtTheLimit(StreamOutcome outcome, StreamId streamId, int maxRows) {
        assertThat(outcome.transportFailure(), nullValue());
        assertThat(outcome.httpStatus(), equalTo(200));
        assertThat(((Map<?, ?>) outcome.lines().getFirst()).get(STREAM_ID_FIELD), equalTo(streamId.encoded()));
        assertThat(outcome.rowCount(), equalTo((long) maxRows));
        assertThat(outcome.terminal(), equalTo(EsqlStreamTestUtils.Terminal.FOOTER));
        assertThat("the query did not finish", outcome.terminalLine().get("complete"), equalTo(false));
    }

    /** The pages that were stored have none missing between them. */
    private static void assertNoPageMissing(List<Integer> seqs) {
        for (int i = 0; i < seqs.size(); i++) {
            assertThat(seqs.get(i), equalTo(seqs.get(0) + i));
        }
    }

    /** The number of pages the query produces when nothing stops it. */
    private int totalPages() {
        return (numberOfDocs() + pageSize() - 1) / pageSize();
    }

    /** The task manager of the node the stream id names, which is the node that runs the stream task. */
    private TaskManager taskManagerOf(StreamId streamId) {
        for (TransportService transportService : internalCluster().getInstances(TransportService.class)) {
            if (transportService.getLocalNode().getId().equals(streamId.taskId().getNodeId())) {
                return transportService.getTaskManager();
            }
        }
        throw new AssertionError("no node has the id [" + streamId.taskId().getNodeId() + "]");
    }

    /**
     * Starts the POST with a query that lets its first page through and then blocks, so that its stream task keeps running. The response
     * ends at {@code maxRows} rows if it is not null. The stream id is queued when the first row arrives.
     */
    private Future<StreamOutcome> startStoringStream(String store, @Nullable Integer maxRows) {
        scriptPermits.drainPermits();
        scriptWaits.drainPermits();
        scriptPermits.release(pageSize());
        String body;
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject().field("query", "FROM test | KEEP foo, pause_me | LIMIT 1000").field("store", store);
            builder.startObject("pragma")
                .field("page_size", pageSize())
                .field(QueryPragmas.DATA_PARTITIONING.getKey(), "shard")
                .endObject();
            builder.field("accept_pragma_risks", true);
            if (maxRows != null) {
                builder.field("max_rows", maxRows);
            }
            body = Strings.toString(builder.endObject());
        } catch (IOException e) {
            throw new AssertionError("failed to build stream request body", e);
        }
        EsqlStreamTestUtils.StreamGate gate = (lineIndex, line, control) -> {
            if (lineIndex == 0) {
                assertThat(line, instanceOf(Map.class));
                Object streamId = ((Map<?, ?>) line).get(STREAM_ID_FIELD);
                assertThat("the first line carries the stream id", streamId, notNullValue());
                streamIds.offer((String) streamId);
            }
        };
        return executor.submit(() -> EsqlStreamTestUtils.stream(getRestClient(), body, gate));
    }

    private StreamId awaitStreamId() throws InterruptedException {
        String encoded = streamIds.poll(60, TimeUnit.SECONDS);
        assertThat("the stream did not start", encoded, notNullValue());
        return StreamId.decode(encoded);
    }

    /** The stream task of the stream, once the query has produced its first page and is blocked in the runtime field. */
    private EsqlStreamQueryRequestTask awaitBlockedStreamTask(StreamId streamId) throws Exception {
        assertTrue("the query must reach the blocking field", scriptWaits.tryAcquire(30, TimeUnit.SECONDS));
        Task task = taskManagerOf(streamId).getTask(streamId.taskId().getId());
        assertThat(task, instanceOf(EsqlStreamQueryRequestTask.class));
        assertThat(((EsqlStreamQueryRequestTask) task).streamId(), equalTo(streamId));
        return (EsqlStreamQueryRequestTask) task;
    }

    /**
     * Cancels the task and waits for it to end, as {@code CancelStreamTaskService} does. The blocked query does not look at the
     * cancellation, so it is let go once the task is cancelled.
     */
    private void cancelAndAwaitEnd(EsqlStreamQueryRequestTask task) {
        PlainActionFuture<Void> ended = new PlainActionFuture<>();
        taskManagerOf(task.streamId()).cancelTaskAndDescendants(task, "cancelled by the test", true, ended);
        assertTrue("the task is marked as cancelled right away", task.isCancelled());
        scriptPermits.release(numberOfDocs());
        safeGet(ended);
    }

    /**
     * Holds back every shard bulk request to the stream index except the first, which stores the metadata of the started stream, until
     * {@link #releaseHeldBulks()}.
     */
    private void holdBulksToTheStreamIndexAfterTheFirst() {
        holding.set(true);
        AtomicBoolean firstPassed = new AtomicBoolean();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                    // the primary phase of the shard bulk wraps the request
                    boolean toTheStreamIndex = request instanceof TransportReplicationAction.ConcreteShardRequest<?> concrete
                        && concrete.getRequest() instanceof BulkShardRequest bulk
                        && bulk.index().startsWith(INDEX);
                    if (toTheStreamIndex == false || firstPassed.compareAndSet(false, true)) {
                        handler.messageReceived(request, channel, task);
                        return;
                    }
                    synchronized (held) {
                        if (holding.get()) {
                            held.add(() -> handler.messageReceived(request, channel, task));
                            return;
                        }
                    }
                    handler.messageReceived(request, channel, task);
                });
        }
    }

    private void releaseHeldBulks() throws Exception {
        List<CheckedRunnable<Exception>> toRelease;
        synchronized (held) {
            holding.set(false);
            toRelease = List.copyOf(held);
            held.clear();
        }
        for (CheckedRunnable<Exception> bulk : toRelease) {
            bulk.run();
        }
    }

    /** The stored status of the stream, read in realtime, or {@code null} if no metadata is stored. */
    private String status(StreamId streamId) {
        String id = streamId.encoded();
        GetResponse get;
        try {
            get = client().prepareGet(INDEX, id).setRouting(id).get();
        } catch (IndexNotFoundException | NoShardAvailableActionException e) {
            // the index is created by the first write, and its shard may not be started yet: callers retry
            throw new AssertionError("the results index is not ready yet", e);
        }
        return get.isExists() ? (String) get.getSourceAsMap().get(STREAM_STATUS) : null;
    }

    /** The sequence numbers of the pages stored for the stream, in order. */
    private List<Integer> storedPageSeqs(StreamId streamId) {
        indicesAdmin().prepareRefresh(INDEX).get();
        List<Integer> seqs = new ArrayList<>();
        assertResponse(prepareSearch(INDEX).setQuery(termQuery(STREAM_ID_FIELD, streamId.encoded())).setSize(10_000), response -> {
            for (SearchHit hit : response.getHits()) {
                int seq = ((Number) hit.getSourceAsMap().get(PAGE_SEQ_FIELD)).intValue();
                if (seq >= 0) {
                    seqs.add(seq);
                }
            }
        });
        seqs.sort(Integer::compare);
        return seqs;
    }
}
