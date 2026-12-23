/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;
import org.junit.After;
import org.junit.Before;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests {@link ActionStoreWriter} against a real client whose transport is replaced: the action of the store needs a node with the
 * store plugin, and what matters here is what is sent (the action, the records, the origin) and how each answer is mapped.
 */
public class ActionStoreWriterTests extends ESTestCase {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(10);
    private static final Instant NOW = Instant.parse("2026-12-22T10:00:00Z");

    private ThreadPool threadPool;
    private ScriptedClient client;
    private ActionStoreWriter writer;

    @Before
    public void createWriter() {
        threadPool = new TestThreadPool(getTestName());
        client = new ScriptedClient(threadPool);
        writer = new ActionStoreWriter(client);
    }

    @After
    public void terminateThreadPool() {
        terminate(threadPool);
    }

    public void testRecordsAreSentToTheStoreActionWithTheMeteringOrigin() throws Exception {
        List<StoreWriter.StoreRecord> records = List.of(
            new StoreWriter.StoreRecord(UsageTypes.EXTERNAL_SOURCES_CPU, "type:node:node:1", NOW, 1234),
            new StoreWriter.StoreRecord(UsageTypes.EXTERNAL_SOURCES_CPU, "type:node:node:2", NOW.plusSeconds(1), 5)
        );

        assertThat(writer.write(records, TIMEOUT), equalTo(StoreWriter.Outcome.DONE));

        assertThat(client.actions, contains(sameInstance(StoreUsageAction.INSTANCE)));
        assertThat(client.origins, contains(StoreUsageAction.METERING_ORIGIN));
        List<StoreUsageAction.UsageRecord> sent = client.requests.get(0).records();
        assertThat(sent, hasSize(2));
        assertThat(sent.get(0).id(), equalTo("type:node:node:1"));
        assertThat(sent.get(0).timestamp(), equalTo(NOW));
        assertThat(sent.get(0).type(), equalTo(UsageTypes.EXTERNAL_SOURCES_CPU));
        assertThat(sent.get(0).subType(), nullValue());
        assertThat(sent.get(0).quantity(), equalTo(1234L));
        assertThat(sent.get(1).id(), equalTo("type:node:node:2"));
        assertThat(sent.get(1).timestamp(), equalTo(NOW.plusSeconds(1)));
        assertThat(sent.get(1).quantity(), equalTo(5L));
    }

    public void testATooManyRequestsFailureIsARetry() throws Exception {
        client.answer = listener -> listener.onFailure(new EsRejectedExecutionException("the store is busy"));
        assertThat(writer.write(oneRecord(), TIMEOUT), equalTo(StoreWriter.Outcome.RETRY));
    }

    public void testAServiceUnavailableFailureIsARetry() throws Exception {
        client.answer = listener -> listener.onFailure(new ElasticsearchStatusException("not ready", RestStatus.SERVICE_UNAVAILABLE));
        assertThat(writer.write(oneRecord(), TIMEOUT), equalTo(StoreWriter.Outcome.RETRY));
    }

    public void testAnyOtherFailureIsThrown() {
        client.answer = listener -> listener.onFailure(new ElasticsearchStatusException("broken", RestStatus.INTERNAL_SERVER_ERROR));
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> writer.write(oneRecord(), TIMEOUT));
        assertThat(e.getMessage(), equalTo("broken"));
    }

    public void testAnUnansweredCallTimesOut() {
        client.answer = listener -> {};
        expectThrows(TimeoutException.class, () -> writer.write(oneRecord(), TimeValue.timeValueMillis(10)));
    }

    /** A timeout that the store reports is a failure of the call like another: its status (429) says to try later. */
    public void testATimeoutReportedByTheStoreIsMappedByItsStatus() throws Exception {
        client.answer = listener -> listener.onFailure(new ElasticsearchTimeoutException("the store timed out"));
        assertThat(writer.write(oneRecord(), TIMEOUT), equalTo(StoreWriter.Outcome.RETRY));
    }

    public void testAnInterruptIsThrownAsSuch() {
        Thread.currentThread().interrupt();
        try {
            expectThrows(InterruptedException.class, () -> writer.write(oneRecord(), TIMEOUT));
        } finally {
            // Thrown with the flag cleared; make sure that no state leaks into the next test whatever happened.
            Thread.interrupted();
        }
    }

    public void testAFailureThatIsWrappedIsMappedByItsCause() throws Exception {
        client.answer = listener -> listener.onFailure(
            new RemoteTransportException("wrapped", new ElasticsearchStatusException("not ready", RestStatus.SERVICE_UNAVAILABLE))
        );
        assertThat(writer.write(oneRecord(), TIMEOUT), equalTo(StoreWriter.Outcome.RETRY));
    }

    public void testAClientErrorIsThrownNotRetried() {
        client.answer = listener -> listener.onFailure(new ElasticsearchStatusException("denied", RestStatus.FORBIDDEN));
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> writer.write(oneRecord(), TIMEOUT));
        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
    }

    private static List<StoreWriter.StoreRecord> oneRecord() {
        return List.of(new StoreWriter.StoreRecord(UsageTypes.EXTERNAL_SOURCES_CPU, "id", NOW, 1));
    }

    /** A real client whose transport records each call and answers as scripted, success by default. */
    private static final class ScriptedClient extends NoOpClient {
        final List<ActionType<?>> actions = new ArrayList<>();
        final List<StoreUsageAction.Request> requests = new ArrayList<>();
        final List<String> origins = new ArrayList<>();
        Consumer<ActionListener<ActionResponse.Empty>> answer = listener -> listener.onResponse(ActionResponse.Empty.INSTANCE);

        ScriptedClient(ThreadPool threadPool) {
            super(threadPool);
        }

        @Override
        @SuppressWarnings("unchecked") // the writer calls only the store action, whose response is ActionResponse.Empty
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            actions.add(action);
            requests.add((StoreUsageAction.Request) request);
            origins.add(threadPool().getThreadContext().getTransient(ThreadContext.ACTION_ORIGIN_TRANSIENT_NAME));
            answer.accept((ActionListener<ActionResponse.Empty>) listener);
        }
    }
}
