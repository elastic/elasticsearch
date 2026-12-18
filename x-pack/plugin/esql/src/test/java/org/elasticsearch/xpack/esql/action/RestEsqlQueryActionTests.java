/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpNodeClient;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.telemetry.DirectClient;
import org.junit.After;
import org.junit.Before;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

public class RestEsqlQueryActionTests extends ESTestCase {

    private ThreadPool threadPool;

    @Before
    public void setUpThreadPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void tearDownThreadPool() {
        terminate(threadPool);
    }

    public void testSyncQueryCarriesTheClientOfTheRequest() throws Exception {
        EsqlQueryRequest executed = execute(new RestEsqlQueryAction(new EsqlCapabilities.Builder(false).build()), "curl/8.7.1");
        assertThat(executed.directClient(), is(DirectClient.CURL));
    }

    public void testAsyncQueryCarriesTheClientOfTheRequest() throws Exception {
        EsqlQueryRequest executed = execute(
            new RestEsqlAsyncQueryAction(new EsqlCapabilities.Builder(false).build()),
            "elasticsearch-py/9.5.0 (Python/3.12.16; elastic-transport/9.4.2)"
        );
        assertThat(executed.directClient(), is(DirectClient.PYTHON));
    }

    private EsqlQueryRequest execute(BaseRestHandler handler, String userAgent) throws Exception {
        Map<String, List<String>> headers = new HashMap<>(Map.of("User-Agent", List.of(userAgent)));
        RestRequest request = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withHeaders(headers)
            .withContent(new BytesArray("{\"query\": \"FROM idx\"}"), XContentType.JSON)
            .build();
        AtomicReference<ActionRequest> executed = new AtomicReference<>();
        NoOpNodeClient client = new NoOpNodeClient(threadPool) {
            @Override
            public <Request extends ActionRequest, Response extends ActionResponse> Task executeAndReturnTask(
                ActionType<Response> action,
                Request actionRequest,
                ActionListener<Response> listener
            ) {
                executed.set(actionRequest);
                return new CancellableTask(1, "transport", action.name(), "", TaskId.EMPTY_TASK_ID, Map.of());
            }

            @Override
            public String getLocalNodeId() {
                return "node";
            }
        };

        handler.handleRequest(request, new FakeRestChannel(request, true), client);

        assertThat(executed.get(), instanceOf(EsqlQueryRequest.class));
        return (EsqlQueryRequest) executed.get();
    }
}
