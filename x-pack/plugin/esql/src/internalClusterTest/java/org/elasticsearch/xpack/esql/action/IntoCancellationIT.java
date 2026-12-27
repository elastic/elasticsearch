/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.TransportCancelTasksAction;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.not;

/**
 * Cancelling a query while it writes. The query fails with the cancellation instead of returning statistics. The rows that were
 * written by then stay written, as they do for reindex. The query does not wait for the writes that are in flight: they are
 * cancelled with it, and no row is added once they are gone too. How many more rows are written before the write stops depends on
 * how fast the cancellation reaches the node that writes, so that is for the unit tests of the writer.
 * <p>
 * Reads are paused by the {@code pause_me} runtime field of the base class, one permit for each document, so the test decides how
 * many rows are read before it cancels the query.
 */
public class IntoCancellationIT extends AbstractPausableIntegTestCase {

    private static final String DESTINATION = "dest-into";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), MockTransportService.TestPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            // The setting is rejected while the feature flag is off, which would fail the cluster before the tests can be skipped.
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        return settings.build();
    }

    @Before
    public void requireInto() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    /** The rows that were written before the query is cancelled stay written. */
    public void testCancelledWriteKeepsWhatWasWritten() throws Exception {
        assertAcked(
            indicesAdmin().prepareCreate(DESTINATION)
                .setSettings(indexSettings(1, 0))
                .setMapping("foo", "type=long", "pause_me", "type=long")
        );
        scriptPermits.drainPermits();
        // The rows of one page get through, so that they reach the destination before the cancellation.
        scriptPermits.release(pageSize());
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put("data_partitioning", "shard").put("page_size", pageSize()).build());
        String query = "FROM test | KEEP foo, pause_me | INTO " + DESTINATION + " WITH {\"refresh\": false}";
        ActionFuture<EsqlQueryResponse> response = client().execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(query).pragmas(pragmas));
        try {
            assertBusy(() -> {
                refresh(DESTINATION);
                assertThat("the first page is written while the read is paused", count(), equalTo((long) pageSize()));
            });
            cancel(queryTask().taskId());
            Exception e = expectThrows(Exception.class, response);
            assertNotNull("not a cancellation: " + e, ExceptionsHelper.unwrap(e, TaskCancelledException.class));
        } finally {
            scriptPermits.release(numberOfDocs());
        }
        assertBusy(() -> assertThat(tasks(EsqlQueryAction.NAME + "*"), empty()));
        // A cancelled query does not wait for its writes in flight, which are cancelled with it. Once they are gone too, no row
        // is added.
        assertBusy(() -> assertThat(tasks("indices:data/write/bulk*"), empty()));
        refresh(DESTINATION);
        long written = count();
        assertThat("the rows written before the cancellation stay written", written, greaterThanOrEqualTo((long) pageSize()));
        refresh(DESTINATION);
        assertThat("nothing is written after the query is gone", count(), equalTo(written));
    }

    /**
     * The write of the first page is held before it reaches the shard, so that it is in flight for certain when the query is
     * cancelled. The query does not wait for it: it fails with the cancellation while the write is held. The write belongs to the
     * query, so it is cancelled with it, and writes nothing when it goes on.
     */
    public void testWriteInFlightWhenTheQueryIsCancelledWritesNothing() throws Exception {
        assertAcked(
            indicesAdmin().prepareCreate(DESTINATION)
                .setSettings(indexSettings(1, 0))
                .setMapping("foo", "type=long", "pause_me", "type=long")
        );
        // Held at the primary action, which every bulk goes through, whether or not its primary is on the node that sends it. The
        // thread that brings the request is not blocked, as it may be one that the node needs for its other requests: the request
        // is handled later, on another thread.
        CountDownLatch held = new CountDownLatch(1);
        SubscribableListener<Void> released = new SubscribableListener<>();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService service = MockTransportService.getInstance(node);
            service.addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                request.mustIncRef();
                released.addListener(ActionListener.runAfter(ActionListener.wrap(ignored -> {
                    try {
                        handler.messageReceived(request, channel, task);
                    } catch (Exception e) {
                        channel.sendResponse(e);
                    }
                }, channel::sendResponse), request::decRef), service.getThreadPool().generic(), null);
                held.countDown();
            });
        }
        scriptPermits.drainPermits();
        // The rows of one page get through, so that there is a write to hold
        scriptPermits.release(pageSize());
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put("data_partitioning", "shard").put("page_size", pageSize()).build());
        String query = "FROM test | KEEP foo, pause_me | INTO " + DESTINATION + " WITH {\"refresh\": false}";
        ActionFuture<EsqlQueryResponse> response = client().execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(query).pragmas(pragmas));
        try {
            safeAwait(held);
            TaskId queryTask = queryTask().taskId();
            CancelTasksRequest cancel = new CancelTasksRequest().setTargetTaskId(queryTask).setReason("test cancel");
            cancel.setWaitForCompletion(false);
            client().admin().cluster().execute(TransportCancelTasksAction.TYPE, cancel).actionGet();
            // Like EsqlActionTaskIT: the paused reads go on, so that the query gets to see that it is cancelled
            scriptPermits.release(numberOfDocs());
            // With a time limit: a query that waited for the held write would otherwise wait for ever, since the write is only
            // released below
            Exception e = expectThrows(Exception.class, () -> response.actionGet(30, TimeUnit.SECONDS));
            assertNotNull("not a cancellation: " + e, ExceptionsHelper.unwrap(e, TaskCancelledException.class));
            assertBusy(() -> assertThat(tasks(EsqlQueryAction.NAME + "*"), empty()));
            refresh(DESTINATION);
            assertThat("the write is held", count(), equalTo(0L));
        } finally {
            released.onResponse(null);
            scriptPermits.release(numberOfDocs());
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node).clearAllRules();
            }
        }
        assertBusy(() -> assertThat(tasks("indices:data/write/bulk*"), empty()));
        refresh(DESTINATION);
        assertThat("the cancelled write wrote nothing", count(), equalTo(0L));
    }

    private long count() {
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM " + DESTINATION + " | STATS c = COUNT(*)"))) {
            return (long) getValuesList(response).getFirst().getFirst();
        }
    }

    private TaskInfo queryTask() throws Exception {
        List<TaskInfo> found = new ArrayList<>();
        assertBusy(() -> {
            List<TaskInfo> tasks = tasks(EsqlQueryAction.NAME);
            assertThat(tasks, not(empty()));
            found.addAll(tasks);
        });
        return found.getFirst();
    }

    private List<TaskInfo> tasks(String action) {
        return client().admin().cluster().prepareListTasks().setActions(action).setDetailed(true).get().getTasks();
    }

    /** Cancels like {@link EsqlActionTaskIT}: asks for the cancellation, lets the paused reads go on, then waits for the task. */
    private void cancel(TaskId taskId) {
        CancelTasksRequest request = new CancelTasksRequest().setTargetTaskId(taskId).setReason("test cancel");
        request.setWaitForCompletion(false);
        client().admin().cluster().execute(TransportCancelTasksAction.TYPE, request).actionGet();
        scriptPermits.release(numberOfDocs());
        request = new CancelTasksRequest().setTargetTaskId(taskId).setReason("test cancel");
        request.setWaitForCompletion(true);
        client().admin().cluster().execute(TransportCancelTasksAction.TYPE, request).actionGet();
    }
}
