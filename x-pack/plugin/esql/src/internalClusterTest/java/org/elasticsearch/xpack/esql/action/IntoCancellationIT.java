/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.TransportCancelTasksAction;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.not;

/**
 * Cancelling a query while it writes. The rows that were written before the cancellation stay written, as they do for reindex, the
 * query fails with the cancellation instead of returning statistics, and nothing is written once its task is gone: the task waits
 * for the writes that are in flight. How many rows are written before the write stops depends on how fast the cancellation reaches
 * the node that writes, so that is for the unit tests of the writer.
 * <p>
 * Reads are paused by the {@code pause_me} runtime field of the base class, one permit for each document, so the test decides how
 * many rows reach the destination before it cancels the query.
 */
public class IntoCancellationIT extends AbstractPausableIntegTestCase {

    private static final String DESTINATION = "dest-into";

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
        assertBusy(() -> assertThat(tasks(EsqlQueryAction.NAME), empty()));
        // The task of the query waited for its writes, so none is left to add rows later
        assertThat(tasks("indices:data/write/bulk*"), empty());
        refresh(DESTINATION);
        long written = count();
        assertThat("the rows written before the cancellation stay written", written, greaterThanOrEqualTo((long) pageSize()));
        refresh(DESTINATION);
        assertThat("nothing is written after the query is gone", count(), equalTo(written));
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
