/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.StreamFooter;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationField;
import org.elasticsearch.xpack.core.security.authc.AuthenticationTestHelper;
import org.elasticsearch.xpack.esql.plugin.EsqlQueryStatus;
import org.elasticsearch.xpack.esql.streaming.StreamId;

import java.io.IOException;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class EsqlStreamQueryRequestTests extends ESTestCase {

    private static final EsqlStreamListener NOOP_LISTENER = new EsqlStreamListener() {
        @Override
        public void onStart(StreamHeader header, EsqlStreamSubscription subscription) {}

        @Override
        public void onNext(StreamedQueryStats stats, Page page) {}

        @Override
        public void onComplete(StreamFooter footer) {}

        @Override
        public void onError(StreamFooter footer, Throwable throwable) {}
    };

    public void testDropNullColumnsStoredOnRequest() {
        EsqlQueryRequest base = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx");
        assertFalse(new EsqlStreamQueryRequest(base, NOOP_LISTENER, false).dropNullColumns());
        assertTrue(new EsqlStreamQueryRequest(base, NOOP_LISTENER, true).dropNullColumns());
    }

    public void testUnlimitedResultsStoredOnRequest() {
        EsqlQueryRequest base = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx");
        assertFalse(base.unlimitedResults());
        assertFalse(new EsqlStreamQueryRequest(base, NOOP_LISTENER, false).unlimitedResults());
        assertFalse(new EsqlStreamQueryRequest(base, NOOP_LISTENER, false, false).unlimitedResults());
        assertTrue(new EsqlStreamQueryRequest(base, NOOP_LISTENER, false, true).unlimitedResults());
    }

    public void testCreateTaskHoldsStreamId() {
        EsqlStreamQueryRequest request = new EsqlStreamQueryRequest(
            EsqlQueryRequest.syncEsqlQueryRequest("FROM test"),
            NOOP_LISTENER,
            false
        );
        TaskId taskId = randomTaskId();

        Task task = request.createTask(taskId, "transport", EsqlStreamQueryAction.NAME, TaskId.EMPTY_TASK_ID, Map.of());

        EsqlStreamQueryRequestTask streamTask = as(task, EsqlStreamQueryRequestTask.class);
        assertThat(streamTask.getId(), equalTo(taskId.getId()));
        assertThat(streamTask.getAction(), equalTo(EsqlStreamQueryAction.NAME));
        assertThat(streamTask.getDescription(), equalTo("FROM test"));
        assertThat("the tasks API shows what it showed before", streamTask.getStatus(), instanceOf(EsqlQueryStatus.class));
        assertThat(streamTask.streamId().taskId(), equalTo(taskId));
        assertThat(StreamId.decode(streamTask.streamId().encoded()), equalTo(streamTask.streamId()));
        assertThat("the action sets the owner when it starts", streamTask.originHeaders(), nullValue());

        // Task numbers start again when a node restarts, so a later query can get the task id of an earlier one. Its stream is
        // still another stream.
        EsqlStreamQueryRequestTask sameTaskId = as(
            request.createTask(taskId, "transport", EsqlStreamQueryAction.NAME, TaskId.EMPTY_TASK_ID, Map.of()),
            EsqlStreamQueryRequestTask.class
        );
        assertThat(sameTaskId.streamId().taskId(), equalTo(taskId));
        assertThat(sameTaskId.streamId(), not(equalTo(streamTask.streamId())));
    }

    public void testOriginHeadersAreSetOnce() throws IOException {
        // the task is created the way the task manager creates it, and has no owner until the action sets it
        EsqlStreamQueryRequestTask task = as(
            new EsqlStreamQueryRequest(EsqlQueryRequest.syncEsqlQueryRequest("FROM test"), NOOP_LISTENER, false).createTask(
                randomTaskId(),
                "transport",
                EsqlStreamQueryAction.NAME,
                TaskId.EMPTY_TASK_ID,
                Map.of()
            ),
            EsqlStreamQueryRequestTask.class
        );
        Authentication owner = AuthenticationTestHelper.builder().build();
        Map<String, String> headers = Map.of(AuthenticationField.AUTHENTICATION_KEY, owner.encode());

        task.setOriginHeaders(headers);

        assertThat(task.originHeaders(), equalTo(headers));
        expectThrows(AssertionError.class, containsString("set once"), () -> task.setOriginHeaders(Map.of()));
    }

    public void testWriterCompletionIsNullUntilAWriterStarts() {
        EsqlStreamQueryRequestTask task = as(
            new EsqlStreamQueryRequest(EsqlQueryRequest.syncEsqlQueryRequest("FROM test"), NOOP_LISTENER, false).createTask(
                randomTaskId(),
                "transport",
                EsqlStreamQueryAction.NAME,
                TaskId.EMPTY_TASK_ID,
                Map.of()
            ),
            EsqlStreamQueryRequestTask.class
        );
        assertThat("nothing is stored before a writer starts", task.writerCompletion(), nullValue());

        SubscribableListener<Void> writerCompletion = new SubscribableListener<>();
        task.onWriterCreated(writerCompletion);
        assertThat(task.writerCompletion(), sameInstance(writerCompletion));
    }

    /** A task id as the task manager makes it: the id of a node and a task number on that node. */
    private static TaskId randomTaskId() {
        return new TaskId(UUIDs.randomBase64UUID(random()), randomNonNegativeLong());
    }
}
