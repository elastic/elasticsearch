/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.FailedNodeException;
import org.elasticsearch.action.TaskOperationFailure;
import org.elasticsearch.action.admin.cluster.node.tasks.list.ListTasksRequest;
import org.elasticsearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.elasticsearch.action.admin.indices.refresh.RefreshAction;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.action.update.UpdateResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskAwareRequest;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;
import org.elasticsearch.xpack.esql.streaming.ExpiredStreamReaper.Result;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * What a run of {@link ExpiredStreamReaper} removes from the real stream system index. Each test starts the runs itself, with its own clock
 * and check of the cluster nodes, so none waits for an interval or stops a node.
 */
public class ExpiredStreamReaperIT extends AbstractStoredStreamIntegTestCase {

    /** The monotonic clock of the reapers. {@link #run} moves it by {@link ExpiredStreamReaper#TASK_GONE_WAIT}. */
    private final AtomicLong relativeMillis = new AtomicLong();

    /** The reaper waits until every shard copy is refreshed, so the replicas must have started. */
    @Override
    protected Writer createStream(StreamId id) {
        Writer writer = super.createStream(id);
        ensureGreen(EsqlStreamResultsIndexDescriptor.INDEX);
        return writer;
    }

    public void testNothingStored() {
        assertThat(run(reaper(node -> true)), equalTo(new Result(0, 0, 0, 0)));
    }

    public void testRemovesExpiredStreamsAndLeavesTheOthers() {
        List<String> expired = new ArrayList<>();
        List<String> live = new ArrayList<>();
        int expiredCount = between(1, 4);
        for (int i = 0; i < expiredCount; i++) {
            expired.add(expiredStream(between(0, 10)));
        }
        int liveCount = between(1, 4);
        for (int i = 0; i < liveCount; i++) {
            live.add(completedStream(between(0, 10)));
        }

        assertThat(run(reaper(node -> true)), equalTo(new Result(expired.size(), expired.size(), 0, 0)));

        for (String id : expired) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
        for (String id : live) {
            assertThat(metadata(id), notNullValue());
        }
        assertThat(run(reaper(node -> true)), equalTo(new Result(0, 0, 0, 0)));
    }

    public void testRemovesStreamsOfEveryFinalStatus() {
        Writer failed = createStream(streamId(randomNonNegativeLong())).append(3).fail(new ElasticsearchException("failed"));
        Writer canceled = createStream(streamId(randomNonNegativeLong())).append(3).cancel();
        Writer complete = createStream(streamId(randomNonNegativeLong())).complete();
        long now = System.currentTimeMillis();
        setExpiration(failed.id, 0);
        setExpiration(canceled.id, now);
        setExpiration(complete.id, now - 1);

        assertThat(run(reaper(node -> true, storeClient(), now + 1)), equalTo(new Result(3, 3, 0, 0)));

        for (Writer writer : List.of(failed, canceled, complete)) {
            assertThat(storedDocuments(writer.id), equalTo(0L));
        }
    }

    public void testStreamIsLeftUntilItExpires() {
        String id = completedStream(between(1, 3));
        long expiration = System.currentTimeMillis();
        setExpiration(id, expiration);

        // a read at its expiration time still finds the stream, see StreamSearchSecurity
        assertThat(run(reaper(node -> true, storeClient(), expiration)), equalTo(new Result(0, 0, 0, 0)));
        assertThat(metadata(id), notNullValue());
        assertThat(pageExists(id, 0), is(true));

        assertThat(run(reaper(node -> true, storeClient(), expiration + 1)), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    public void testStreamExtendedSinceTheSearchSawItIsKept() {
        String id = expiredStream(between(1, 3));
        // a replica that starts after the extension does not see the stream as expired
        ensureGreen(EsqlStreamResultsIndexDescriptor.INDEX);
        // the search sees the stream as expired from here on
        indicesAdmin().prepareRefresh(EsqlStreamResultsIndexDescriptor.INDEX).get();
        setExpiration(id, farFuture());
        long stored = 1 + metadata(id).completionInfo().pages();
        AtomicReference<BroadcastResponse> missedAShard = new AtomicReference<>(new BroadcastResponse(6, 5, 0, List.of()));
        Client client = answeringRefreshes(missedAShard, new AtomicInteger());

        assertThat(run(reaper(node -> true, client, System.currentTimeMillis())), equalTo(new Result(1, 0, 1, 0)));

        assertThat(metadata(id), notNullValue());
        assertThat("the metadata and every page", storedDocuments(id), equalTo(stored));
    }

    public void testStreamExtendedBeforeTheTombstoneIsKept() {
        String id = expiredByTheClock(between(1, 3));
        long stored = 1 + metadata(id).completionInfo().pages();
        AtomicBoolean extend = new AtomicBoolean(true);
        ExpiredStreamReaper reaper = reaper(node -> true, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof UpdateRequest && extend.compareAndSet(true, false)) {
                    // the update blocks, which the thread that answered the read must not do
                    threadPool().generic().execute(ActionRunnable.wrap(listener, l -> {
                        setExpiration(id, farFuture());
                        super.doExecute(action, request, l);
                    }));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));

        assertThat("the stream was extended", extend.get(), is(false));
        assertThat("the metadata and every page", storedDocuments(id), equalTo(stored));
        assertThat("it has not expired any more", run(reaper), equalTo(new Result(0, 0, 0, 0)));
    }

    public void testExtensionAfterTheTombstoneFails() {
        String id = expiredByTheClock(between(1, 3));
        SystemIndexStreamReader.StoredStream found = safeAwait(l -> new SystemIndexStreamReader(storeClient()).getStoredStream(id, l));
        AtomicBoolean fail = new AtomicBoolean(true);
        // keeps the stream, with its tombstone
        ExpiredStreamReaper reaper = reaper(node -> true, failing(TransportBulkAction.TYPE, fail), System.currentTimeMillis());
        assertThat(run(reaper), equalTo(new Result(1, 0, 0, 1)));

        Exception e = safeAwaitFailure(
            Boolean.class,
            l -> SystemIndexStreamWriter.updateExpiration(
                storeClient(),
                id,
                Instant.ofEpochMilli(farFuture()),
                found.seqNo(),
                found.primaryTerm(),
                l
            )
        );
        assertThat(ExceptionsHelper.unwrapCause(e), instanceOf(VersionConflictEngineException.class));
        assertThat(metadata(id).expiration(), equalTo(Instant.EPOCH));

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    /** The replica may not have the tombstone yet, and only another write waits for it. */
    public void testTombstoneIsWrittenAgainBeforeThePagesAreDeleted() {
        String id = completedStream(between(1, 3));
        setExpiration(id, 0);
        List<String> steps = new CopyOnWriteArrayList<>();
        Client client = new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof UpdateRequest) {
                    super.doExecute(action, request, listener.delegateFailure((l, response) -> {
                        steps.add("tombstone " + ((UpdateResponse) response).getResult());
                        l.onResponse(response);
                    }));
                } else {
                    if (request instanceof BulkRequest) {
                        steps.add("delete of the pages sent");
                    }
                    super.doExecute(action, request, listener);
                }
            }
        };

        assertThat(run(reaper(node -> true, client, System.currentTimeMillis())), equalTo(new Result(1, 1, 0, 0)));

        assertThat(steps, equalTo(List.of("tombstone UPDATED", "delete of the pages sent")));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    public void testFinishesFailedDelete() {
        String id = completedStream(between(1, 10));
        Client failingBulks = failing(TransportBulkAction.TYPE, new AtomicBoolean(true));
        safeAwaitFailure(Boolean.class, l -> new SystemIndexStreamDeleter(failingBulks).delete(id, false, l));
        assertThat(metadata(id).expiration().toEpochMilli(), equalTo(0L));
        assertThat(safeAwait((ActionListener<Boolean> l) -> new SystemIndexStreamDeleter(storeClient()).delete(id, false, l)), is(false));
        assertThat(pageExists(id, 0), is(true));

        assertThat(run(reaper(node -> true)), equalTo(new Result(1, 1, 0, 0)));

        assertThat(storedDocuments(id), equalTo(0L));
    }

    public void testRunningStreamIsLeftWhileItsTaskRuns() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        try {
            Writer writer = createStream(task.streamId()).append(2).append(1);
            setExpiration(writer.id, 0);
            ExpiredStreamReaper reaper = reaper(node -> true);

            for (int i = 0; i < 3; i++) {
                assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
            }

            assertThat("the metadata and two pages", storedDocuments(writer.id), equalTo(3L));
            // with a final status it is removed
            writer.cancel();
            assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
            assertThat(storedDocuments(writer.id), equalTo(0L));
        } finally {
            unregister(task);
        }
    }

    /** As after a restart of the node, or a failure of the writer. */
    public void testRunningStreamWithoutATaskOnItsNodeIsRemovedByTheSecondRun() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1).append(1);
        setExpiration(writer.id, 0);
        ExpiredStreamReaper reaper = reaper(node -> true);

        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        assertThat("the metadata and two pages", storedDocuments(writer.id), equalTo(3L));

        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    /** After a restart the node starts its numbers again. The removal waits until the other query has ended. */
    public void testRunningStreamIsLeftWhileAnotherStreamQueryHasItsTaskNumber() {
        EsqlStreamQueryRequestTask otherQuery = registerStreamTask();
        Writer writer;
        ExpiredStreamReaper reaper = reaper(node -> true);
        try {
            writer = createStream(streamId(otherQuery.getId())).append(1);
            assertThat(writer.id, not(equalTo(otherQuery.streamId().encoded())));
            setExpiration(writer.id, 0);
            for (int i = 0; i < 2; i++) {
                assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
            }
        } finally {
            unregister(otherQuery);
        }

        assertThat("the first run that finds the task gone", run(reaper), equalTo(new Result(1, 0, 1, 0)));
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    /** It says nothing about the task: the stream is left, and what earlier runs found still counts. */
    public void testRunningStreamIsLeftWhileItsNodeDoesNotListItsTasks() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1);
        setExpiration(writer.id, 0);
        AtomicReference<Consumer<ActionListener<ListTasksResponse>>> answer = new AtomicReference<>();
        ExpiredStreamReaper reaper = reaper(node -> true, new FilterClient(storeClient()) {
            @Override
            @SuppressWarnings("unchecked") // the response of a list tasks request is a ListTasksResponse
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof ListTasksRequest && answer.get() != null) {
                    answer.get().accept((ActionListener<ListTasksResponse>) listener);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());
        ElasticsearchException cause = new ElasticsearchException("simulated");
        List<Consumer<ActionListener<ListTasksResponse>>> failures = List.of(
            l -> l.onFailure(cause),
            // as when the node cannot be reached or does not answer in time
            l -> l.onResponse(new ListTasksResponse(List.of(), List.of(), List.of(new FailedNodeException(nodeId, "simulated", cause)))),
            l -> l.onResponse(new ListTasksResponse(List.of(), List.of(new TaskOperationFailure(nodeId, 1, cause)), List.of()))
        );

        for (var failure : failures) {
            answer.set(failure);
            assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        }
        answer.set(null);
        assertThat("the first run that finds the task gone", run(reaper), equalTo(new Result(1, 0, 1, 0)));
        for (var failure : failures) {
            answer.set(failure);
            assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        }
        assertThat("the metadata and one page", storedDocuments(writer.id), equalTo(2L));

        answer.set(null);
        assertThat("without another wait", run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    /** Only for a running stream, only if it is in the cluster, and no other node. */
    public void testNodeIsAskedOnceInARunForItsStreamQueries() {
        expiredStream(1);
        List<Writer> running = List.of(
            createStream(streamId(randomNonNegativeLong())),
            createStream(streamId(randomNonNegativeLong())),
            createStream(new StreamId(new TaskId("a_node_that_left", randomNonNegativeLong()), UUIDs.randomBase64UUID(random())))
        );
        for (Writer writer : running) {
            setExpiration(writer.id, 0);
        }
        List<ListTasksRequest> requests = new CopyOnWriteArrayList<>();
        ExpiredStreamReaper reaper = reaper(nodeId::equals, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof ListTasksRequest listTasks) {
                    requests.add(listTasks);
                }
                super.doExecute(action, request, listener);
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(4, 1, 3, 0)));
        assertThat(requests, hasSize(1));
        assertThat(requests.getFirst().getNodes(), arrayContaining(nodeId));
        assertThat(requests.getFirst().getActions(), arrayContaining(EsqlStreamQueryAction.NAME));

        assertThat(run(reaper), equalTo(new Result(3, 3, 0, 0)));
        assertThat("each run asks again", requests, hasSize(2));
        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0)));
        assertThat("no running stream", requests, hasSize(2));
    }

    /** Nothing says how many pages it has, and they were never refreshed. */
    public void testRunningStreamWhoseNodeIsGoneIsRemovedByTheSecondRun() {
        int pages = between(0, 10);
        Writer writer = createStream(streamId(randomNonNegativeLong()));
        for (int p = 0; p < pages; p++) {
            writer.append(between(1, 5));
        }
        setExpiration(writer.id, 0);
        String other = completedStream(between(1, 5));
        ExpiredStreamReaper reaper = reaper(node -> false);

        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        assertThat(metadata(writer.id), notNullValue());
        for (int seq = 0; seq < pages; seq++) {
            assertThat(pageExists(writer.id, seq), is(true));
        }

        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
        assertThat(metadata(other), notNullValue());
        assertThat(pageExists(other, 0), is(true));
    }

    public void testRunningStreamWithFinalStatusBeforeTheSecondRunIsRemovedByItsPages() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(2);
        setExpiration(writer.id, 0);
        AtomicBoolean pageSearch = new AtomicBoolean();
        ExpiredStreamReaper reaper = reaper(node -> false, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (isPageSearch(request)) {
                    pageSearch.set(true);
                }
                super.doExecute(action, request, listener);
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        writer.complete();
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));

        assertThat(storedDocuments(writer.id), equalTo(0L));
        assertThat(pageSearch.get(), is(false));
    }

    /**
     * The search of the run returns a final status that the deleter then does not read, as after the loss of the only shard copy that
     * had it. No run has made sure that the stream has no writer, so it is left, and the runs after it treat it as any running stream.
     */
    public void testStreamWhoseFinalStatusIsGoneAfterTheSearchIsLeftAsARunningOne() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1);
        // not the epoch, which is what a tombstone stores
        setExpiration(writer.id, 1);
        StreamMetadata running = metadata(writer.id);
        assertThat(running.status(), equalTo(StreamMetadata.Status.RUNNING));
        writer.complete();
        AtomicBoolean loseFinalStatus = new AtomicBoolean(true);
        AtomicBoolean pageSearch = new AtomicBoolean();
        ExpiredStreamReaper reaper = reaper(node -> false, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (isPageSearch(request)) {
                    pageSearch.set(true);
                }
                if (request instanceof GetRequest && loseFinalStatus.compareAndSet(true, false)) {
                    // the read of the deleter, which comes after the search of the run
                    ActionListener.run(
                        listener,
                        l -> storeClient().index(
                            StreamMetadataDocument.indexRequest(running),
                            l.delegateFailureAndWrap((next, indexed) -> super.doExecute(action, request, next))
                        )
                    );
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        assertThat(loseFinalStatus.get(), is(false));
        assertThat(pageSearch.get(), is(false));
        StreamMetadata left = metadata(writer.id);
        assertThat(left.status(), equalTo(StreamMetadata.Status.RUNNING));
        assertThat("no tombstone was written", left.expiration().toEpochMilli(), equalTo(1L));
        assertThat(pageExists(writer.id, 0), is(true));

        // the first run that finds it running only remembers that its task is gone
        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        assertThat(pageSearch.get(), is(false));
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(pageSearch.get(), is(true));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    public void testTaskThatIsFoundAgainStartsOver() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        try {
            Writer writer = createStream(task.streamId()).append(1);
            setExpiration(writer.id, 0);
            AtomicBoolean inCluster = new AtomicBoolean(false);
            ExpiredStreamReaper reaper = reaper(node -> inCluster.get());

            assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
            // the node is back, and still runs the query
            inCluster.set(true);
            assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
            inCluster.set(false);
            assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
            assertThat(metadata(writer.id), notNullValue());
            assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
            assertThat(storedDocuments(writer.id), equalTo(0L));
        } finally {
            unregister(task);
        }
    }

    /** With every status, a stream that ended or lost its writer before it stored a page. */
    public void testMetadataWithoutPagesIsRemoved() {
        List<String> ids = List.of(
            createStream(streamId(randomNonNegativeLong())).complete().id,
            createStream(streamId(randomNonNegativeLong())).fail(new ElasticsearchException("failed")).id,
            createStream(streamId(randomNonNegativeLong())).cancel().id,
            createStream(streamId(randomNonNegativeLong())).id
        );
        for (String id : ids) {
            setExpiration(id, 0);
        }
        ExpiredStreamReaper reaper = reaper(node -> true);

        assertThat("the running one is seen for the first time", run(reaper), equalTo(new Result(4, 3, 1, 0)));
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));

        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
    }

    /** As after a run that deleted some of the pages and then failed. */
    public void testStreamWhosePagesAreGoneInPartIsRemoved() {
        Writer finished = createStream(streamId(randomNonNegativeLong())).append(1).append(1).append(1);
        finished.complete();
        Writer running = createStream(streamId(randomNonNegativeLong())).append(1).append(1).append(1);
        for (String id : List.of(finished.id, running.id)) {
            setExpiration(id, 0);
            storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, pageId(id, between(0, 2))).setRouting(id).get();
        }
        ExpiredStreamReaper reaper = reaper(node -> true);

        assertThat(run(reaper), equalTo(new Result(2, 1, 1, 0)));
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));

        assertThat(storedDocuments(finished.id), equalTo(0L));
        assertThat(storedDocuments(running.id), equalTo(0L));
    }

    public void testSeveralSearchesAndTheLimitOfARun() {
        int streams = between(6, 12);
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < streams; i++) {
            ids.add(expiredStream(between(0, 2)));
        }
        int limit = between(3, streams - 1);
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            storeClient(),
            node -> true,
            () -> false,
            System::currentTimeMillis,
            relativeMillis::get,
            StreamMetrics.NOOP,
            2,
            limit
        );

        assertThat(run(reaper), equalTo(new Result(limit, limit, 0, 0)));
        int left = streams - limit;
        while (left > 0) {
            int next = Math.min(left, limit);
            assertThat(run(reaper), equalTo(new Result(next, next, 0, 0)));
            left -= next;
        }
        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
    }

    /** The run still reaches every stream it can remove, wherever the search order puts it. */
    public void testSkippedStreamsDoNotUseUpTheLimitOfARun() {
        int limit = between(2, 4);
        int running = limit + between(1, 3);
        List<String> skipped = new ArrayList<>();
        for (int i = 0; i < running; i++) {
            Writer writer = createStream(streamId(randomNonNegativeLong()));
            setExpiration(writer.id, 0);
            skipped.add(writer.id);
        }
        // fewer than the limit, so that the run goes through every stream
        List<String> expired = new ArrayList<>();
        for (int i = 0; i < limit - 1; i++) {
            expired.add(expiredStream(between(0, 2)));
        }
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            storeClient(),
            node -> true,
            () -> false,
            System::currentTimeMillis,
            relativeMillis::get,
            StreamMetrics.NOOP,
            2,
            limit
        );

        assertThat(run(reaper), equalTo(new Result(running + expired.size(), expired.size(), running, 0)));
        for (String id : expired) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
        for (String id : skipped) {
            assertThat(metadata(id), notNullValue());
        }
    }

    /** A search for 0 streams answers without hits, which are as many as it asked for. The run ends all the same. */
    public void testSearchWithoutHitsEndsTheRun() {
        String id = expiredStream(between(0, 2));
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            storeClient(),
            node -> true,
            () -> false,
            System::currentTimeMillis,
            relativeMillis::get,
            StreamMetrics.NOOP,
            0,
            1
        );

        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0)));
        assertThat(metadata(id), notNullValue());
    }

    /** As {@link #testSkippedStreamsDoNotUseUpTheLimitOfARun}, for the streams whose removal fails. */
    public void testFailedStreamsDoNotUseUpTheLimitOfARun() {
        int limit = between(3, 5);
        // fewer of each than the limit, so that the run goes through every stream
        List<String> failing = new ArrayList<>();
        List<String> firstPages = new ArrayList<>();
        for (int i = 0; i < limit - 1; i++) {
            String id = expiredStream(between(1, 2));
            failing.add(id);
            firstPages.add(pageId(id, 0));
        }
        List<String> expired = new ArrayList<>();
        for (int i = 0; i < limit - 1; i++) {
            expired.add(expiredStream(between(0, 2)));
        }
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof BulkRequest bulk && firstPages.contains(bulk.requests().getFirst().id())) {
                    listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, node -> true, () -> false, System::currentTimeMillis, relativeMillis::get, StreamMetrics.NOOP, 2, limit);

        assertThat(run(reaper), equalTo(new Result(failing.size() + expired.size(), expired.size(), 0, failing.size())));
        for (String id : expired) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
        for (String id : failing) {
            assertThat(metadata(id), notNullValue());
        }
    }

    /** The failed streams have a limit of their own, so that a run in which everything fails ends too. */
    public void testRunEndsAfterAsManyFailedStreamsAsItsLimit() {
        int limit = between(1, 3);
        for (int i = 0; i < limit + 2; i++) {
            expiredStream(between(1, 2));
        }
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            failing(TransportBulkAction.TYPE, new AtomicBoolean(true)),
            node -> true,
            () -> false,
            System::currentTimeMillis,
            relativeMillis::get,
            StreamMetrics.NOOP,
            between(1, 5),
            limit
        );

        assertThat(run(reaper), equalTo(new Result(limit, 0, 0, limit)));
    }

    /** A stream that is left after its metadata was read, here one extended since the search saw it, has cost a try. So it counts. */
    public void testStreamsLeftAfterATryCountTowardsTheLimitOfARun() {
        int limit = between(1, 3);
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < limit + 2; i++) {
            ids.add(expiredStream(between(0, 2)));
        }
        // a replica that starts after the extension does not see the streams as expired
        ensureGreen(EsqlStreamResultsIndexDescriptor.INDEX);
        // the search sees the streams as expired from here on
        indicesAdmin().prepareRefresh(EsqlStreamResultsIndexDescriptor.INDEX).get();
        for (String id : ids) {
            setExpiration(id, farFuture());
        }
        Client client = answeringRefreshes(new AtomicReference<>(new BroadcastResponse(6, 5, 0, List.of())), new AtomicInteger());
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            client,
            node -> true,
            () -> false,
            System::currentTimeMillis,
            relativeMillis::get,
            StreamMetrics.NOOP,
            between(1, 5),
            limit
        );

        assertThat(run(reaper), equalTo(new Result(limit, 0, limit, 0)));
        for (String id : ids) {
            assertThat(metadata(id), notNullValue());
        }
    }

    /** It is no proof that the pages are gone: a node may not have the index for a moment. */
    public void testIndexNotFoundWhileDeletingPagesKeepsTheMetadata() {
        String finished = expiredStream(2);
        Writer running = createStream(streamId(randomNonNegativeLong())).append(1).append(1);
        setExpiration(running.id, 0);
        AtomicBoolean fail = new AtomicBoolean(false);
        ExpiredStreamReaper reaper = reaper(node -> false, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                IndexNotFoundException notFound = new IndexNotFoundException(EsqlStreamResultsIndexDescriptor.INDEX);
                if (fail.get() && request instanceof BulkRequest bulk) {
                    // as when the primary cannot be reached until the bulk times out
                    BulkItemResponse[] items = new BulkItemResponse[bulk.requests().size()];
                    for (int i = 0; i < items.length; i++) {
                        DocWriteRequest<?> delete = bulk.requests().get(i);
                        items[i] = BulkItemResponse.failure(
                            i,
                            delete.opType(),
                            new BulkItemResponse.Failure(delete.index(), delete.id(), notFound)
                        );
                    }
                    @SuppressWarnings("unchecked") // the response of a bulk is a BulkResponse
                    Response response = (Response) new BulkResponse(items, 1);
                    listener.onResponse(response);
                } else if (fail.get() && isPageSearch(request)) {
                    listener.onFailure(notFound);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());
        fail.set(true);
        assertThat("the running stream is seen for the first time", run(reaper), equalTo(new Result(2, 0, 1, 1)));
        assertThat(run(reaper), equalTo(new Result(2, 0, 0, 2)));
        assertThat("the metadata and two pages", storedDocuments(finished), equalTo(3L));
        assertThat("the metadata and two pages", storedDocuments(running.id), equalTo(3L));

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(2, 2, 0, 0)));
        assertThat(storedDocuments(finished), equalTo(0L));
        assertThat(storedDocuments(running.id), equalTo(0L));
    }

    /** The stream counts as a failure once, and the next run finds nothing. */
    public void testIndexDeletedDuringTheRun() {
        for (boolean finalStatus : new boolean[] { true, false }) {
            Writer writer = createStream(streamId(randomNonNegativeLong())).append(1);
            if (finalStatus) {
                writer.complete();
            }
            setExpiration(writer.id, 0);
            AtomicBoolean deleteIndex = new AtomicBoolean(true);
            ExpiredStreamReaper reaper = reaper(node -> false, new FilterClient(storeClient()) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    boolean removesPages = request instanceof BulkRequest || isPageSearch(request);
                    if (removesPages && deleteIndex.compareAndSet(true, false)) {
                        // deleting the index blocks, which the thread that answered the search must not do
                        threadPool().generic().execute(ActionRunnable.wrap(listener, l -> {
                            storeClient().admin().indices().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX).get();
                            super.doExecute(action, request, l);
                        }));
                    } else {
                        super.doExecute(action, request, listener);
                    }
                }
            }, System.currentTimeMillis());

            if (finalStatus == false) {
                assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
            }
            assertThat("final status: " + finalStatus, run(reaper), equalTo(new Result(1, 0, 0, 1)));
            assertThat("the index was deleted", deleteIndex.get(), is(false));
            assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0)));
        }
    }

    /**
     * What {@link StreamResultsMaintenanceService} hands to its reaper: the cluster nodes, a monotonic clock and the metrics. The services
     * of the nodes only run every hour here.
     */
    public void testServiceRemovesAStreamOnceItsNodeHasBeenGoneLongEnough() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        Writer running = createStream(task.streamId()).append(1);
        StreamId ofNodeThatLeft = new StreamId(
            new TaskId(UUIDs.randomBase64UUID(random()), randomNonNegativeLong()),
            UUIDs.randomBase64UUID(random())
        );
        Writer abandoned = createStream(ofNodeThatLeft).append(1);
        setExpiration(running.id, 0);
        setExpiration(abandoned.id, 0);

        AtomicLong shift = new AtomicLong();
        TestThreadPool threadPool = new TestThreadPool(getTestName()) {
            @Override
            public long relativeTimeInMillis() {
                return super.relativeTimeInMillis() + shift.get();
            }
        };
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ClusterState state = internalCluster().getInstance(ClusterService.class, nodeName).state();
        String primaryNodeId = state.routingTable(ProjectId.DEFAULT)
            .index(EsqlStreamResultsIndexDescriptor.INDEX)
            .shard(0)
            .primaryShard()
            .currentNodeId();
        String primaryNodeName = state.nodes().get(primaryNodeId).getName();
        StreamResultsMaintenanceService service = new StreamResultsMaintenanceService(
            internalCluster().getInstance(ClusterService.class, primaryNodeName),
            primaryNodeId,
            Settings.builder().put(StreamResultsMaintenanceService.STREAM_RESULTS_CLEANUP_INTERVAL_SETTING.getKey(), "1s").build(),
            threadPool,
            client(primaryNodeName),
            new StreamMetrics(registry)
        );
        try {
            service.start();
            service.clusterChanged(new ClusterChangedEvent(getTestName(), state, ClusterState.EMPTY_STATE));

            // each one shows that a run has gone through the others too
            for (long removed = 1; removed <= 2; removed++) {
                long expected = removed;
                expiredStream(1);
                assertBusy(() -> assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(expected)));
            }
            assertThat("the metadata and one page", storedDocuments(abandoned.id), equalTo(2L));

            shift.set(ExpiredStreamReaper.TASK_GONE_WAIT.millis());
            assertBusy(() -> {
                assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(3L));
                assertThat(storedDocuments(abandoned.id), equalTo(0L));
            });
            expiredStream(1);
            assertBusy(() -> assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(4L)));
            assertThat("its task runs", storedDocuments(running.id), equalTo(2L));
        } finally {
            service.close();
            terminate(threadPool);
            unregister(task);
        }
    }

    public void testRemovesExpiredStreamsWithoutExpensiveQueries() {
        List<String> expired = List.of(expiredStream(1), expiredStream(0), expiredStream(2));
        List<String> live = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            live.add(completedStream(1));
        }
        AtomicInteger searches = new AtomicInteger();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof SearchRequest) {
                    searches.incrementAndGet();
                }
                super.doExecute(action, request, listener);
            }
        },
            node -> true,
            () -> false,
            System::currentTimeMillis,
            relativeMillis::get,
            StreamMetrics.NOOP,
            2,
            ExpiredStreamReaper.MAX_STREAMS_PER_RUN
        );

        updateClusterSettings(Settings.builder().put(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey(), false));
        try {
            assertThat(run(reaper), equalTo(new Result(3, 3, 0, 0)));
        } finally {
            updateClusterSettings(Settings.builder().putNull(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey()));
        }

        assertThat("the second search reaches the first stream that has not expired", searches.get(), equalTo(2));
        for (String id : expired) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
        for (String id : live) {
            assertThat("the metadata and one page", storedDocuments(id), equalTo(2L));
        }
    }

    public void testFailingStreamIsLeftForTheNextRun() {
        String failing = expiredStream(between(1, 5));
        List<String> others = List.of(expiredStream(between(1, 5)), expiredStream(0), expiredStream(between(1, 5)));
        AtomicBoolean fail = new AtomicBoolean(true);
        ExpiredStreamReaper reaper = reaper(node -> true, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (fail.get() && request instanceof BulkRequest bulk && bulk.requests().getFirst().id().equals(pageId(failing, 0))) {
                    listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(4, 3, 0, 1)));
        assertThat(metadata(failing), notNullValue());
        for (String id : others) {
            assertThat(storedDocuments(id), equalTo(0L));
        }

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(failing), equalTo(0L));
    }

    public void testRunningStreamWhosePagesCannotBeFoundOrDeletedKeepsItsMetadata() {
        for (boolean search : new boolean[] { true, false }) {
            Writer writer = createStream(streamId(randomNonNegativeLong())).append(2).append(2);
            setExpiration(writer.id, 0);
            AtomicBoolean fail = new AtomicBoolean(true);
            ExpiredStreamReaper reaper = reaper(node -> false, new FilterClient(storeClient()) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    if (fail.get() && (search ? isPageSearch(request) : request instanceof BulkRequest)) {
                        listener.onFailure(new ElasticsearchException("simulated failure"));
                    } else {
                        super.doExecute(action, request, listener);
                    }
                }
            }, System.currentTimeMillis());

            assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
            assertThat("search: " + search, run(reaper), equalTo(new Result(1, 0, 0, 1)));
            assertThat("the metadata and two pages", storedDocuments(writer.id), equalTo(3L));

            fail.set(false);
            assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
            assertThat(storedDocuments(writer.id), equalTo(0L));
        }
    }

    public void testRemovesRunningStreamWithoutExpensiveQueries() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1).append(1);
        setExpiration(writer.id, 0);
        ExpiredStreamReaper reaper = reaper(node -> true);

        updateClusterSettings(Settings.builder().put(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey(), false));
        try {
            assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
            assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        } finally {
            updateClusterSettings(Settings.builder().putNull(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey()));
        }

        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    /**
     * The search may miss pages then, and they would stay without metadata. An unavailable shard is not counted as failed, it is only
     * missing from the successful ones.
     */
    public void testRunningStreamIsLeftByARunWhoseRefreshMissedAShard() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1);
        setExpiration(writer.id, 0);
        AtomicReference<BroadcastResponse> incomplete = new AtomicReference<>();
        ExpiredStreamReaper reaper = reaper(node -> false, answeringRefreshes(incomplete, new AtomicInteger()), System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        // a page that no refresh has made searchable yet
        writer.append(1);

        for (BroadcastResponse response : List.of(new BroadcastResponse(6, 5, 1, List.of()), new BroadcastResponse(6, 5, 0, List.of()))) {
            incomplete.set(response);
            assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
            assertThat(metadata(writer.id), notNullValue());
            assertThat(pageExists(writer.id, 0), is(true));
            assertThat(pageExists(writer.id, 1), is(true));
        }

        incomplete.set(null);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    /** A running stream that is left because the second refresh missed a shard copy has had no try. So it does not count. */
    public void testStreamLeftAfterAnIncompleteRefreshDoesNotUseUpTheLimitOfARun() {
        Writer one = createStream(streamId(randomNonNegativeLong())).append(1);
        Writer other = createStream(streamId(randomNonNegativeLong())).append(1);
        // a search returns the streams in the order of their ids
        Writer first = one.id.compareTo(other.id) < 0 ? one : other;
        Writer second = first == one ? other : one;
        setExpiration(first.id, 0);
        setExpiration(second.id, 0);
        AtomicReference<BroadcastResponse> incomplete = new AtomicReference<>();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            answeringRefreshes(incomplete, new AtomicInteger()),
            node -> false,
            () -> false,
            System::currentTimeMillis,
            relativeMillis::get,
            StreamMetrics.NOOP,
            between(1, 5),
            1
        );
        assertThat("the nodes of both are seen gone for the first time", run(reaper), equalTo(new Result(2, 0, 2, 0)));

        second.complete();
        // the search sees the final status from here on
        indicesAdmin().prepareRefresh(EsqlStreamResultsIndexDescriptor.INDEX).get();
        incomplete.set(new BroadcastResponse(6, 5, 0, List.of()));

        assertThat("the first is left without a try, so the run goes on", run(reaper), equalTo(new Result(2, 1, 1, 0)));
        assertThat(metadata(first.id), notNullValue());
        assertThat(storedDocuments(second.id), equalTo(0L));
    }

    /** As {@link #testRunningStreamIsLeftByARunWhoseRefreshMissedAShard}, for a refresh that fails as a whole. */
    public void testRunningStreamIsLeftByARunWhoseSecondRefreshFails() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1);
        setExpiration(writer.id, 0);
        AtomicBoolean fail = new AtomicBoolean(false);
        AtomicInteger refreshes = new AtomicInteger();
        ExpiredStreamReaper reaper = reaper(node -> false, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == RefreshAction.INSTANCE && fail.get() && refreshes.incrementAndGet() == 2) {
                    listener.onFailure(new ElasticsearchException("simulated failure of the second refresh"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());
        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));

        fail.set(true);
        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        assertThat(refreshes.get(), equalTo(2));
        assertThat("the metadata and one page", storedDocuments(writer.id), equalTo(2L));

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    /** Another refresh would most likely miss the shard too. */
    public void testIncompleteRefreshIsNotRepeatedInTheRun() {
        int streams = between(2, 4);
        for (int i = 0; i < streams; i++) {
            setExpiration(createStream(streamId(randomNonNegativeLong())).id, 0);
        }
        String finished = expiredStream(between(0, 2));
        AtomicReference<BroadcastResponse> incomplete = new AtomicReference<>();
        AtomicInteger refreshes = new AtomicInteger();
        ExpiredStreamReaper reaper = reaper(node -> false, answeringRefreshes(incomplete, refreshes), System.currentTimeMillis());
        assertThat(run(reaper), equalTo(new Result(streams + 1, 1, streams, 0)));
        assertThat(storedDocuments(finished), equalTo(0L));

        incomplete.set(new BroadcastResponse(6, 5, 0, List.of()));
        refreshes.set(0);
        assertThat(run(reaper), equalTo(new Result(streams, 0, streams, 0)));
        assertThat("one at the start of the run and one for the first stream", refreshes.get(), equalTo(2));

        incomplete.set(null);
        assertThat(run(reaper), equalTo(new Result(streams, streams, 0, 0)));
    }

    /** Runs before the wait has passed leave the stream, and do not start the wait again. */
    public void testRunningStreamIsLeftUntilItsNodeHasBeenGoneLongEnough() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1);
        setExpiration(writer.id, 0);
        ExpiredStreamReaper reaper = reaper(node -> false);
        long firstSeen = relativeMillis.get();
        // not the constant, so that a shorter one fails here
        long wait = TimeValue.timeValueMinutes(10).millis();

        for (long elapsed : new long[] { 0, 1000, wait / 2, wait - 1 }) {
            relativeMillis.set(firstSeen + elapsed);
            assertThat("after " + elapsed + "ms", safeAwait(reaper::runOnce), equalTo(new Result(1, 0, 1, 0)));
        }
        assertThat("the metadata and one page", storedDocuments(writer.id), equalTo(2L));

        relativeMillis.set(firstSeen + wait);
        assertThat(safeAwait(reaper::runOnce), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    /** The node of the stream was back for a moment. */
    public void testPageStoredAfterTheFirstRefreshOfTheRunIsRemoved() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1);
        setExpiration(writer.id, 0);
        AtomicBoolean appendBeforeSearch = new AtomicBoolean(false);
        ExpiredStreamReaper reaper = reaper(node -> false, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof SearchRequest && appendBeforeSearch.compareAndSet(true, false)) {
                    // appending blocks, which the thread that answered the refresh must not do
                    threadPool().generic().execute(ActionRunnable.wrap(listener, l -> {
                        writer.append(1);
                        super.doExecute(action, request, l);
                    }));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());
        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));

        appendBeforeSearch.set(true);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));

        assertThat("the page was stored during the run", writer.pages, equalTo(2));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    /** The refresh of one stream does not stand for the streams after it: the node of a later one may have written since. */
    public void testEveryRunningStreamIsRefreshedBeforeItsPagesAreDeleted() {
        Writer one = createStream(streamId(randomNonNegativeLong())).append(1);
        Writer other = createStream(streamId(randomNonNegativeLong())).append(1);
        // a search returns the streams in the order of their ids, and the run removes them in that order
        Writer first = one.id.compareTo(other.id) < 0 ? one : other;
        Writer second = first == one ? other : one;
        setExpiration(first.id, 0);
        setExpiration(second.id, 0);
        AtomicBoolean appendBeforePageSearch = new AtomicBoolean(false);
        AtomicInteger refreshes = new AtomicInteger();
        ExpiredStreamReaper reaper = reaper(node -> false, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == RefreshAction.INSTANCE) {
                    refreshes.incrementAndGet();
                }
                if (isPageSearch(request) && appendBeforePageSearch.compareAndSet(true, false)) {
                    // the first stream has had its refresh. Appending blocks, which the thread that answered the refresh must not do
                    threadPool().generic().execute(ActionRunnable.wrap(listener, l -> {
                        second.append(1);
                        super.doExecute(action, request, l);
                    }));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());
        assertThat(run(reaper), equalTo(new Result(2, 0, 2, 0)));

        appendBeforePageSearch.set(true);
        refreshes.set(0);
        assertThat(run(reaper), equalTo(new Result(2, 2, 0, 0)));

        assertThat("the page was stored during the run", second.pages, equalTo(2));
        assertThat(storedDocuments(first.id), equalTo(0L));
        assertThat("a page that the search did not find stays without metadata", storedDocuments(second.id), equalTo(0L));
        assertThat("one at the start of the run, and one for each stream", refreshes.get(), equalTo(3));
    }

    /**
     * The run ends at its limit, by a stop or by a failed search. The next one removes the stream it did not reach, without another wait.
     */
    public void testRunThatEndsEarlyRemembersTheStreamsItDidNotReach() {
        for (String end : List.of("limit", "stop", "failed search")) {
            StreamId one = streamId(randomNonNegativeLong());
            StreamId other = streamId(randomNonNegativeLong());
            // the search returns the streams in the order of their ids
            boolean inOrder = one.encoded().compareTo(other.encoded()) < 0;
            Writer running = createStream(inOrder ? other : one).append(1);
            setExpiration(running.id, 0);

            AtomicBoolean endEarly = new AtomicBoolean(false);
            AtomicBoolean stopped = new AtomicBoolean(false);
            AtomicInteger searches = new AtomicInteger();
            ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    if (request instanceof SearchRequest && endEarly.get()) {
                        if (end.equals("stop")) {
                            stopped.set(true);
                        } else if (end.equals("failed search") && searches.incrementAndGet() == 2) {
                            listener.onFailure(new ElasticsearchException("simulated failure of the second search"));
                            return;
                        }
                    }
                    super.doExecute(action, request, listener);
                }
            },
                node -> false,
                stopped::get,
                System::currentTimeMillis,
                relativeMillis::get,
                StreamMetrics.NOOP,
                1,
                end.equals("limit") ? 1 : ExpiredStreamReaper.MAX_STREAMS_PER_RUN
            );
            assertThat(end, run(reaper), equalTo(new Result(1, 0, 1, 0)));

            // it comes before the running stream, and a search returns one stream
            String finished = createStream(inOrder ? one : other).complete().id;
            setExpiration(finished, 0);
            endEarly.set(true);
            if (end.equals("failed search")) {
                safeAwaitFailure(Result.class, reaper::runOnce);
            } else {
                assertThat(end, run(reaper), equalTo(new Result(1, 1, 0, 0)));
            }
            assertThat(end, storedDocuments(finished), equalTo(0L));
            assertThat(end, metadata(running.id), notNullValue());

            endEarly.set(false);
            stopped.set(false);
            assertThat(end, run(reaper), equalTo(new Result(1, 1, 0, 0)));
            assertThat(end, storedDocuments(running.id), equalTo(0L));
        }
    }

    /** But not if a shard did not answer the search. */
    public void testStreamThatIsGoneIsForgotten() {
        StreamId id = streamId(randomNonNegativeLong());
        Writer writer = createStream(id);
        setExpiration(writer.id, 0);
        AtomicBoolean shardMissing = new AtomicBoolean(false);
        ExpiredStreamReaper reaper = reaper(node -> false, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof SearchRequest && shardMissing.get()) {
                    // the shard of the stream did not answer, so there are no hits
                    @SuppressWarnings("unchecked") // the response of a search is a SearchResponse
                    Response response = (Response) SearchResponseUtils.response(SearchHits.EMPTY_WITHOUT_TOTAL_HITS)
                        .shards(6, 5, 0)
                        .shardFailures(new ShardSearchFailure(new ElasticsearchException("simulated failure of a shard")))
                        .build();
                    ActionListener.respondAndRelease(listener, response);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());
        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));

        // gone, and stored again under the same id: a first sighting
        storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, writer.id).setRouting(writer.id).get();
        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0)));
        setExpiration(createStream(id).id, 0);
        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));

        // not found by an incomplete search: still remembered, so the next run removes it
        shardMissing.set(true);
        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0)));
        shardMissing.set(false);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    /** As {@link #testStreamExtendedSinceTheSearchSawItIsKept}, for a running stream. */
    public void testRunningStreamExtendedDuringTheRunIsKept() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1);
        setExpiration(writer.id, 0);
        AtomicBoolean extend = new AtomicBoolean(false);
        AtomicInteger refreshes = new AtomicInteger();
        ExpiredStreamReaper reaper = reaper(node -> false, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                // the second refresh comes after the search, right before the pages are deleted
                if (action == RefreshAction.INSTANCE && extend.get() && refreshes.incrementAndGet() == 2) {
                    threadPool().generic().execute(ActionRunnable.wrap(listener, l -> {
                        setExpiration(writer.id, farFuture());
                        super.doExecute(action, request, l);
                    }));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());
        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));

        extend.set(true);
        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));

        assertThat("the stream was extended", refreshes.get(), equalTo(2));
        assertThat("the metadata and one page", storedDocuments(writer.id), equalTo(2L));
    }

    public void testRunningStreamWithAGapInItsPages() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1).append(1).append(1);
        storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, pageId(writer.id, 1)).setRouting(writer.id).get();
        setExpiration(writer.id, 0);
        ExpiredStreamReaper reaper = reaper(node -> false);

        run(reaper);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));

        assertThat(storedDocuments(writer.id), equalTo(0L));
        assertThat(metadata(writer.id), nullValue());
    }

    /** It has an unknown status, as a newer node may write. It fails on every run and stays. */
    public void testUnreadableMetadataIsLeftAndDoesNotStopTheOthers() {
        String unreadable = completedStream(2);
        String other = completedStream(between(0, 3));
        storeClient().update(
            new UpdateRequest(EsqlStreamResultsIndexDescriptor.INDEX, unreadable).routing(unreadable)
                .doc(Map.of(EsqlStreamResultsIndexDescriptor.STREAM_STATUS, "A_STATUS_OF_A_NEWER_NODE"))
        ).actionGet(SAFE_AWAIT_TIMEOUT);
        setExpiration(unreadable, 0);
        setExpiration(other, 0);
        ExpiredStreamReaper reaper = reaper(node -> true);

        assertThat(run(reaper), equalTo(new Result(2, 1, 0, 1)));
        assertThat(storedDocuments(other), equalTo(0L));

        assertThat(run(reaper), equalTo(new Result(1, 0, 0, 1)));
        assertThat("the metadata and two pages", storedDocuments(unreadable), equalTo(3L));
    }

    /** The stream id is missing, or is not the id of the document. */
    public void testMetadataWithoutItsStreamIdIsAFailure() {
        String template = completedStream(0);
        Map<String, Object> source = new HashMap<>(
            storeClient().prepareGet(EsqlStreamResultsIndexDescriptor.INDEX, template).setRouting(template).get().getSourceAsMap()
        );
        source.put(EsqlStreamResultsIndexDescriptor.STREAM_EXPIRATION_TIME_FIELD, 0);
        for (String storedId : new String[] { null, template }) {
            if (storedId == null) {
                source.remove(EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD);
            } else {
                source.put(EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD, storedId);
            }
            String damaged = streamId(randomNonNegativeLong()).encoded();
            storeClient().prepareIndex(EsqlStreamResultsIndexDescriptor.INDEX).setId(damaged).setRouting(damaged).setSource(source).get();
            String other = expiredStream(1);

            ExpiredStreamReaper reaper = reaper(node -> true);
            assertThat("stored id " + storedId, run(reaper), equalTo(new Result(2, 1, 0, 1)));
            assertThat(storedDocuments(other), equalTo(0L));
            assertThat(metadata(template), notNullValue());

            storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, damaged).setRouting(damaged).get();
        }
    }

    /** The run goes on and ends. */
    public void testExceptionWhileLookingAtAStreamIsAFailureOfThatStream() {
        StreamId one = streamId(randomNonNegativeLong());
        StreamId other = streamId(randomNonNegativeLong());
        boolean inOrder = one.encoded().compareTo(other.encoded()) < 0;
        // it comes first, so the run goes on to the running stream in the listener of its removal
        String finished = createStream(inOrder ? one : other).append(1).complete().id;
        Writer running = createStream(inOrder ? other : one);
        setExpiration(finished, 0);
        setExpiration(running.id, 0);
        ExpiredStreamReaper reaper = reaper(node -> { throw new IllegalStateException("simulated bug"); });

        assertThat(run(reaper), equalTo(new Result(2, 1, 0, 1)));
        assertThat(storedDocuments(finished), equalTo(0L));
        assertThat(metadata(running.id), notNullValue());
    }

    public void testFailureOfTheRunCarriesTheFirstFailureOfAStream() {
        expiredStream(1);
        expiredStream(1);
        AtomicInteger searches = new AtomicInteger();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof BulkRequest) {
                    listener.onFailure(new ElasticsearchException("simulated failure of a stream"));
                } else if (request instanceof SearchRequest && searches.incrementAndGet() == 2) {
                    listener.onFailure(new ElasticsearchException("simulated failure of the run"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        },
            node -> true,
            () -> false,
            System::currentTimeMillis,
            relativeMillis::get,
            StreamMetrics.NOOP,
            1,
            ExpiredStreamReaper.MAX_STREAMS_PER_RUN
        );

        Exception failure = safeAwaitFailure(Result.class, reaper::runOnce);
        assertThat(failure.getMessage(), equalTo("simulated failure of the run"));
        assertThat(failure.getSuppressed().length, equalTo(1));
        assertThat(failure.getSuppressed()[0].getCause().getMessage(), equalTo("simulated failure of a stream"));
    }

    public void testRunAfterTheMetadataCouldNotBeDeleted() {
        String id = expiredStream(between(1, 5));
        AtomicBoolean fail = new AtomicBoolean(true);
        Exception failure = new ElasticsearchException("simulated failure of the delete of the metadata");
        ExpiredStreamReaper reaper = reaper(node -> true, failingDeletes(fail, failure), System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(1, 0, 0, 1)));
        assertThat(pageExists(id, 0), is(false));
        assertThat(metadata(id), notNullValue());

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    public void testIndexNotFoundForTheMetadataIsNotARemoval() {
        String id = expiredStream(between(0, 5));
        AtomicBoolean fail = new AtomicBoolean(true);
        Exception failure = new IndexNotFoundException(EsqlStreamResultsIndexDescriptor.INDEX);
        ExpiredStreamReaper reaper = reaper(node -> true, failingDeletes(fail, failure), System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        assertThat(metadata(id), notNullValue());

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    /** As {@link #testRunAfterTheMetadataCouldNotBeDeleted}, for a running stream. */
    public void testRunAfterTheMetadataOfARunningStreamCouldNotBeDeleted() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1).append(1);
        setExpiration(writer.id, 0);
        AtomicBoolean fail = new AtomicBoolean(true);
        Exception failure = new ElasticsearchException("simulated failure of the delete of the metadata");
        ExpiredStreamReaper reaper = reaper(node -> false, failingDeletes(fail, failure), System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        assertThat(run(reaper), equalTo(new Result(1, 0, 0, 1)));
        assertThat(pageExists(writer.id, 0), is(false));
        assertThat(pageExists(writer.id, 1), is(false));
        assertThat(metadata(writer.id), notNullValue());

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    public void testStoppedRunEndsBeforeTheNextSearch() {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(expiredStream(between(0, 2)));
        }
        AtomicBoolean stopped = new AtomicBoolean(false);
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof SearchRequest) {
                    // stopped while the first search is on its way
                    stopped.set(true);
                }
                super.doExecute(action, request, listener);
            }
        },
            node -> true,
            stopped::get,
            System::currentTimeMillis,
            relativeMillis::get,
            StreamMetrics.NOOP,
            2,
            ExpiredStreamReaper.MAX_STREAMS_PER_RUN
        );

        assertThat(run(reaper), equalTo(new Result(2, 2, 0, 0)));

        long left = ids.stream().filter(id -> metadata(id) != null).count();
        assertThat(left, equalTo(3L));
    }

    /** One warning for each run with failures, whether one stream failed or several. */
    public void testCountsAndWarnsAboutFailures() {
        for (int failing : List.of(1, between(2, 4))) {
            List<String> firstPages = new ArrayList<>();
            for (int i = 0; i < failing; i++) {
                firstPages.add(pageId(expiredStream(between(1, 5)), 0));
            }
            String other = expiredStream(between(0, 5));
            AtomicBoolean fail = new AtomicBoolean(true);
            RecordingMeterRegistry registry = new RecordingMeterRegistry();
            ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    if (fail.get() && request instanceof BulkRequest bulk && firstPages.contains(bulk.requests().getFirst().id())) {
                        listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
                    } else {
                        super.doExecute(action, request, listener);
                    }
                }
            }, node -> true, () -> false, System::currentTimeMillis, relativeMillis::get, new StreamMetrics(registry));

            MockLog.assertThatLogger(
                () -> assertThat(run(reaper), equalTo(new Result(failing + 1, 1, 0, failing))),
                ExpiredStreamReaper.class,
                new MockLog.SeenEventExpectation(
                    "the failures of the run",
                    ExpiredStreamReaper.class.getCanonicalName(),
                    Level.WARN,
                    "failed to remove [" + failing + "] expired streams of the test*"
                ),
                new MockLog.LoggingExpectation() {
                    private final AtomicInteger warnings = new AtomicInteger();

                    @Override
                    public void match(LogEvent event) {
                        if (event.getLevel() == Level.WARN) {
                            warnings.incrementAndGet();
                        }
                    }

                    @Override
                    public void assertMatched() {
                        assertThat("one warning for the run, and none for each stream", warnings.get(), equalTo(1));
                    }
                }
            );
            assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(1L));
            assertThat(counted(registry, StreamMetrics.REAPER_FAILURES_TOTAL), equalTo((long) failing));
            assertThat(storedDocuments(other), equalTo(0L));

            fail.set(false);
            MockLog.assertThatLogger(
                () -> assertThat(run(reaper), equalTo(new Result(failing, failing, 0, 0))),
                ExpiredStreamReaper.class,
                new MockLog.UnseenEventExpectation("no warning", ExpiredStreamReaper.class.getCanonicalName(), Level.WARN, "*")
            );
            assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(1L + failing));
            assertThat(counted(registry, StreamMetrics.REAPER_FAILURES_TOTAL), equalTo((long) failing));
        }
    }

    /** {@link ExpiredStreamReaper#run} removes the streams, and completes only once it has. */
    public void testRunCompletesOnceTheStreamsAreRemoved() {
        String id = expiredStream(between(1, 3));
        PlainActionFuture<Runnable> deleteOfTheMetadata = new PlainActionFuture<>();
        ExpiredStreamReaper reaper = reaper(node -> true, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof DeleteRequest) {
                    // the last step of the run, held back until the test lets it go
                    deleteOfTheMetadata.onResponse(() -> super.doExecute(action, request, listener));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());
        PlainActionFuture<Void> completed = new PlainActionFuture<>();

        reaper.run(completed);

        Runnable delete = safeGet(deleteOfTheMetadata);
        assertThat("the pages are gone", pageExists(id, 0), is(false));
        assertThat("the run is still removing the stream", completed.isDone(), is(false));
        delete.run();
        safeGet(completed);
        assertThat(storedDocuments(id), equalTo(0L));
    }

    /**
     * The refresh or the search fails. {@link ExpiredStreamReaper#run} still completes without a failure, so that the next run is
     * scheduled.
     */
    public void testRunThatFailsIsAWarningAndStillCompletes() {
        String id = expiredStream(between(0, 3));
        for (ActionType<?> failed : List.of(RefreshAction.INSTANCE, TransportSearchAction.TYPE)) {
            ExpiredStreamReaper reaper = reaper(node -> true, failing(failed, new AtomicBoolean(true)), System.currentTimeMillis());
            MockLog.assertThatLogger(
                () -> safeAwaitFailure(Result.class, reaper::runOnce),
                ExpiredStreamReaper.class,
                new MockLog.SeenEventExpectation(
                    "the failure of the run",
                    ExpiredStreamReaper.class.getCanonicalName(),
                    Level.WARN,
                    "failed to remove the expired streams of the test*"
                )
            );
            safeAwait((ActionListener<Void> l) -> reaper.run(l));
            assertThat(metadata(id), notNullValue());
        }

        assertThat(run(reaper(node -> true)), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    /** A run that removes nothing still counts every stream it could not remove, and so does the run after it. */
    public void testRunInWhichEveryStreamFailsCountsEachOfThem() {
        int streams = between(2, 4);
        for (int i = 0; i < streams; i++) {
            expiredStream(between(1, 2));
        }
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            failing(TransportBulkAction.TYPE, new AtomicBoolean(true)),
            node -> true,
            () -> false,
            System::currentTimeMillis,
            relativeMillis::get,
            new StreamMetrics(registry)
        );

        assertThat(run(reaper), equalTo(new Result(streams, 0, 0, streams)));
        assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(0L));
        assertThat(counted(registry, StreamMetrics.REAPER_FAILURES_TOTAL), equalTo((long) streams));

        assertThat(run(reaper), equalTo(new Result(streams, 0, 0, streams)));
        assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(0L));
        assertThat(counted(registry, StreamMetrics.REAPER_FAILURES_TOTAL), equalTo(2L * streams));
    }

    /** The second search fails. */
    public void testRunThatFailsAfterItRemovedStreamsCountsThem() {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(expiredStream(between(0, 2)));
        }
        AtomicInteger searches = new AtomicInteger();
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof SearchRequest && searches.incrementAndGet() == 2) {
                    listener.onFailure(new ElasticsearchException("simulated failure of the second search"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        },
            node -> true,
            () -> false,
            System::currentTimeMillis,
            relativeMillis::get,
            new StreamMetrics(registry),
            2,
            ExpiredStreamReaper.MAX_STREAMS_PER_RUN
        );

        safeAwaitFailure(Result.class, reaper::runOnce);

        assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(2L));
        assertThat(
            "the failure of a run is not the failure of a stream",
            counted(registry, StreamMetrics.REAPER_FAILURES_TOTAL),
            equalTo(0L)
        );
        assertThat(ids.stream().filter(id -> metadata(id) != null).count(), equalTo(3L));

        assertThat(run(reaper), equalTo(new Result(3, 3, 0, 0)));
        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
    }

    /**
     * A search that timed out answers with the hits it had by then, or with none, as if there were no more. The run removes those, and
     * fails, so that it is not taken for a run that went through every stream.
     */
    public void testSearchThatTimedOutIsAFailureOfTheRun() {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ids.add(expiredStream(between(0, 2)));
        }
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof SearchRequest) {
                    super.doExecute(action, request, listener.delegateFailureAndWrap((l, response) -> {
                        // the real hits, in an answer that says that the search timed out
                        SearchResponse timedOut = SearchResponseUtils.response(((SearchResponse) response).getHits())
                            .timedOut(true)
                            .build();
                        try {
                            @SuppressWarnings("unchecked") // the response of a search is a SearchResponse
                            Response answer = (Response) timedOut;
                            l.onResponse(answer);
                        } finally {
                            timedOut.decRef();
                        }
                    }));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        },
            node -> true,
            () -> false,
            System::currentTimeMillis,
            relativeMillis::get,
            StreamMetrics.NOOP,
            2,
            ExpiredStreamReaper.MAX_STREAMS_PER_RUN
        );

        // two hits, as many as the search asks for: they are removed, and there is no second search
        assertThat(safeAwaitFailure(Result.class, reaper::runOnce), instanceOf(ElasticsearchTimeoutException.class));
        assertThat(ids.stream().filter(id -> metadata(id) != null).count(), equalTo(1L));

        // one hit
        assertThat(safeAwaitFailure(Result.class, reaper::runOnce), instanceOf(ElasticsearchTimeoutException.class));
        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }

        // no hit
        assertThat(safeAwaitFailure(Result.class, reaper::runOnce), instanceOf(ElasticsearchTimeoutException.class));
    }

    /** It answers with the pages it found, but there may be more. */
    public void testPageSearchThatMayMissPagesKeepsTheMetadata() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1).append(1);
        setExpiration(writer.id, 0);
        AtomicReference<UnaryOperator<SearchResponseUtils.SearchResponseBuilder>> incomplete = new AtomicReference<>();
        ExpiredStreamReaper reaper = reaper(node -> false, new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (isPageSearch(request) && incomplete.get() != null) {
                    super.doExecute(action, request, listener.delegateFailureAndWrap((l, response) -> {
                        SearchResponse changed = incomplete.get()
                            .apply(SearchResponseUtils.response(((SearchResponse) response).getHits()))
                            .build();
                        try {
                            @SuppressWarnings("unchecked") // the response of a search is a SearchResponse
                            Response answer = (Response) changed;
                            l.onResponse(answer);
                        } finally {
                            changed.decRef();
                        }
                    }));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());
        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));

        ShardSearchFailure failure = new ShardSearchFailure(new ElasticsearchException("simulated failure of a shard"));
        List<UnaryOperator<SearchResponseUtils.SearchResponseBuilder>> answers = List.of(
            response -> response.shards(1, 1, 0).timedOut(true),
            response -> response.shards(1, 0, 0).shardFailures(failure),
            response -> response.shards(1, 0, 0)
        );
        for (var answer : answers) {
            incomplete.set(answer);
            assertThat(run(reaper), equalTo(new Result(1, 0, 0, 1)));
            assertThat("the metadata and two pages", storedDocuments(writer.id), equalTo(3L));
        }

        incomplete.set(null);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    /** As when the primary of shard 0 moves during a run. No stream loses its metadata before its pages. */
    public void testTwoReapersAtOnce() {
        List<String> ids = new ArrayList<>();
        int ended = between(2, 5);
        for (int i = 0; i < ended; i++) {
            ids.add(expiredStream(between(0, 5)));
        }
        int running = between(1, 3);
        for (int i = 0; i < running; i++) {
            Writer writer = createStream(streamId(randomNonNegativeLong())).append(1).append(1);
            setExpiration(writer.id, 0);
            ids.add(writer.id);
        }
        ExpiredStreamReaper first = reaper(node -> false);
        ExpiredStreamReaper second = reaper(node -> false);
        // each reaper has seen the running streams once, so both remove them now
        run(first);
        run(second);

        PlainActionFuture<Result> firstRun = new PlainActionFuture<>();
        PlainActionFuture<Result> secondRun = new PlainActionFuture<>();
        first.runOnce(firstRun);
        second.runOnce(secondRun);
        Result firstResult = firstRun.actionGet(SAFE_AWAIT_TIMEOUT);
        Result secondResult = secondRun.actionGet(SAFE_AWAIT_TIMEOUT);

        for (String id : ids) {
            if (metadata(id) == null) {
                assertThat("no page without its metadata, after " + firstResult + " and " + secondResult, storedDocuments(id), equalTo(0L));
            }
        }
        run(first);
        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
    }

    /** The sum of what a counter recorded. */
    private static long counted(RecordingMeterRegistry registry, String counter) {
        return registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, counter).stream().mapToLong(Measurement::getLong).sum();
    }

    /** The search for the pages of one stream, the only one with a routing. */
    private static boolean isPageSearch(ActionRequest request) {
        return request instanceof SearchRequest search && search.routing() != null;
    }

    /** The task of a stream query on the node of the test, as the stream POST registers it. */
    private EsqlStreamQueryRequestTask registerStreamTask() {
        TaskAwareRequest request = new AbstractTransportRequest() {
            @Override
            public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
                return new EsqlStreamQueryRequestTask("a query", id, type, action, parentTaskId, headers, null, streamId(id));
            }
        };
        return (EsqlStreamQueryRequestTask) taskManager().register("transport", EsqlStreamQueryAction.NAME, request);
    }

    private void unregister(Task task) {
        taskManager().unregister(task);
    }

    private TaskManager taskManager() {
        return internalCluster().getInstance(TransportService.class, nodeName).getTaskManager();
    }

    /** Counts refreshes, and answers them with {@code response} while it is set, without a refresh. */
    private Client answeringRefreshes(AtomicReference<BroadcastResponse> response, AtomicInteger refreshes) {
        return new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == RefreshAction.INSTANCE) {
                    refreshes.incrementAndGet();
                    if (response.get() != null) {
                        @SuppressWarnings("unchecked") // the response of a refresh is a BroadcastResponse
                        Response answer = (Response) response.get();
                        listener.onResponse(answer);
                        return;
                    }
                }
                super.doExecute(action, request, listener);
            }
        };
    }

    /** Fails the delete of metadata, the only one outside a bulk, with {@code failure}. */
    private Client failingDeletes(AtomicBoolean fail, Exception failure) {
        return new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> type,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof DeleteRequest && fail.get()) {
                    listener.onFailure(failure);
                } else {
                    super.doExecute(type, request, listener);
                }
            }
        };
    }

    /** A completed stream that has expired. */
    private String expiredStream(int pages) {
        String id = completedStream(pages);
        setExpiration(id, randomBoolean() ? 0 : System.currentTimeMillis() - 1);
        return id;
    }

    /** As {@link #expiredStream}, but never by a tombstone. */
    private String expiredByTheClock(int pages) {
        String id = completedStream(pages);
        setExpiration(id, System.currentTimeMillis() - 1);
        return id;
    }

    private ExpiredStreamReaper reaper(Predicate<String> nodeInCluster) {
        return reaper(nodeInCluster, storeClient(), System.currentTimeMillis());
    }

    private ExpiredStreamReaper reaper(Predicate<String> nodeInCluster, Client client, long nowMillis) {
        return new ExpiredStreamReaper(
            "the test",
            client,
            nodeInCluster,
            () -> false,
            () -> nowMillis,
            relativeMillis::get,
            StreamMetrics.NOOP
        );
    }

    /** One run, after which {@link ExpiredStreamReaper#TASK_GONE_WAIT} passes. */
    private Result run(ExpiredStreamReaper reaper) {
        Result result = safeAwait(reaper::runOnce);
        relativeMillis.addAndGet(ExpiredStreamReaper.TASK_GONE_WAIT.millis());
        return result;
    }

    /** Fails the requests of {@code action} while {@code fail} is set. */
    private Client failing(ActionType<?> action, AtomicBoolean fail) {
        return new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> type,
                Request request,
                ActionListener<Response> listener
            ) {
                if (type == action && fail.get()) {
                    listener.onFailure(new ElasticsearchException("simulated failure of [" + action.name() + "]"));
                } else {
                    super.doExecute(type, request, listener);
                }
            }
        };
    }
}
