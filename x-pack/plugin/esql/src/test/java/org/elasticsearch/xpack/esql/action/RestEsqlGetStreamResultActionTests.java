/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestResponseUtils;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpNodeClient;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests the route, the registration and the parameter parsing of {@code GET /_query/stream/{id}}.
 */
public class RestEsqlGetStreamResultActionTests extends ESTestCase {

    private static RestRequest request(Map<String, String> params) {
        Map<String, String> all = new HashMap<>(params);
        // the REST layer puts the path parameters into the same map
        all.put("id", "the-id");
        return new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withMethod(RestRequest.Method.GET)
            .withPath("/_query/stream/the-id")
            .withParams(all)
            .build();
    }

    private static GetStreamResultRequest parse(Map<String, String> params) {
        return RestEsqlGetStreamResultAction.parseRequest(request(params));
    }

    // ---- route and registration ----

    public void testRoute() {
        RestEsqlGetStreamResultAction handler = new RestEsqlGetStreamResultAction();
        List<RestHandler.Route> routes = handler.routes();
        assertThat(routes, hasSize(1));
        assertThat(routes.get(0).getMethod(), equalTo(RestRequest.Method.GET));
        assertThat(routes.get(0).getPath(), equalTo("/_query/stream/{id}"));
        assertThat(handler.getName(), equalTo("esql_get_stream_result"));
    }

    // ---- parameters that are accepted ----

    public void testDefaults() {
        GetStreamResultRequest get = parse(Map.of());
        assertThat(get.streamId(), equalTo("the-id"));
        assertThat(get.offset(), equalTo(0L));
        assertThat("no max_rows means no limit", get.hasRowLimit(), equalTo(false));
        assertThat("no max_bytes means no limit", get.hasByteLimit(), equalTo(false));
        assertThat(get.waitTimeout(), equalTo(GetStreamResultRequest.DEFAULT_WAIT_TIMEOUT));
        assertThat("no keep_alive leaves the expiration time as it is", get.keepAlive(), nullValue());
    }

    public void testKeepAliveIsParsed() {
        assertThat(parse(Map.of("keep_alive", "2h")).keepAlive(), equalTo(TimeValue.timeValueHours(2)));
        assertThat(parse(Map.of("keep_alive", "1ms")).keepAlive(), equalTo(TimeValue.timeValueMillis(1)));
    }

    public void testValues() {
        GetStreamResultRequest get = parse(Map.of("offset", "1000", "max_rows", "50", "max_bytes", "1mb", "wait_timeout", "2s"));
        assertThat(get.offset(), equalTo(1000L));
        assertThat(get.maxRows(), equalTo(50L));
        assertThat(get.maxBytes(), equalTo(1024L * 1024L));
        assertThat(get.waitTimeout(), equalTo(TimeValue.timeValueSeconds(2)));
    }

    public void testZeroLimitsMeanStatusOnly() {
        assertThat(parse(Map.of("max_rows", "0")).statusOnly(), equalTo(true));
        assertThat(parse(Map.of("max_bytes", "0")).statusOnly(), equalTo(true));
    }

    /** A whole number without a unit is a count of bytes. A size with a unit, such as {@code 1mb}, is covered by {@link #testValues}. */
    public void testMaxBytesAsABareNumberIsABytesCount() {
        assertThat(parse(Map.of("max_bytes", "1048576")).maxBytes(), equalTo(1048576L));
    }

    public void testWaitTimeoutAtTheUpperLimitIsAccepted() {
        assertThat(parse(Map.of("wait_timeout", "5m")).waitTimeout(), equalTo(GetStreamResultRequest.MAX_WAIT_TIMEOUT));
    }

    public void testZeroWaitTimeoutMeansNoWait() {
        for (String value : new String[] { "0", "0s" }) {
            assertThat(value, parse(Map.of("wait_timeout", value)).waitTimeout().millis(), equalTo(0L));
        }
    }

    // ---- parameters that are rejected ----

    /**
     * A value that cannot be parsed, a fractional limit, a negative offset, limit or wait_timeout, a wait_timeout above the upper
     * limit, and a keep_alive that is not greater than zero are all a 400.
     */
    public void testInvalidValuesAreBadRequests() {
        for (Map<String, String> params : List.of(
            Map.of("offset", "-1"),
            Map.of("offset", "abc"),
            Map.of("max_rows", "-1"),
            Map.of("max_rows", "-5"),
            Map.of("max_rows", "x"),
            Map.of("max_rows", "2.5"),
            Map.of("max_bytes", "-1"),
            Map.of("max_bytes", "lots"),
            Map.of("max_bytes", "2048.5"),
            Map.of("wait_timeout", "soon"),
            Map.of("wait_timeout", "-1"),
            Map.of("wait_timeout", "-1s"),
            Map.of("wait_timeout", "-2s"),
            Map.of("wait_timeout", "6m"),
            Map.of("keep_alive", "later"),
            Map.of("keep_alive", "0"),
            Map.of("keep_alive", "0s"),
            Map.of("keep_alive", "-1"),
            Map.of("keep_alive", "-1s")
        )) {
            RuntimeException e = expectThrows(RuntimeException.class, () -> parse(params));
            assertThat("a bad request for " + params, ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
        }
    }

    public void testAKeepAliveThatIsNotPositiveIsNamedInTheError() {
        for (String value : new String[] { "0", "0s", "-1", "-1s" }) {
            expectThrows(
                IllegalArgumentException.class,
                containsString("[keep_alive] must be greater than 0"),
                () -> parse(Map.of("keep_alive", value))
            );
        }
    }

    /** The handler reads nothing but the parameters above, so the REST layer rejects every other one as unrecognized. */
    public void testUnrecognizedParametersAreRejected() {
        String parameter = randomFrom("wait_for_completion_timeout", "ids");
        RestRequest request = request(Map.of(parameter, "x"));
        // the request is refused before anything runs, so the client is not used
        expectThrows(
            IllegalArgumentException.class,
            containsString("unrecognized parameter: [" + parameter + "]"),
            () -> new RestEsqlGetStreamResultAction().handleRequest(request, new FakeRestChannel(request, true), null)
        );
    }

    /** NDJSON is the only format, so a request for another one is refused before anything runs, and the client is not used. */
    public void testAFormatOtherThanNdjsonIsRejected() {
        RestRequest byParameter = request(Map.of("format", "csv"));
        expectThrows(
            IllegalArgumentException.class,
            containsString("[format] must be [ndjson] for [GET /_query/stream/{id}], got [csv]"),
            () -> new RestEsqlGetStreamResultAction().handleRequest(byParameter, new FakeRestChannel(byParameter, true), null)
        );
        RestRequest byHeader = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withMethod(RestRequest.Method.GET)
            .withPath("/_query/stream/the-id")
            .withParams(new HashMap<>(Map.of("id", "the-id")))
            .withHeaders(Map.of("Accept", List.of("text/csv")))
            .build();
        expectThrows(
            IllegalArgumentException.class,
            containsString("[Accept] must allow [application/x-ndjson] for [GET /_query/stream/{id}], got [text/csv]"),
            () -> new RestEsqlGetStreamResultAction().handleRequest(byHeader, new FakeRestChannel(byHeader, true), null)
        );
    }

    // ---- execution ----

    public void testExecutesTheActionAndAnswersNotFoundWhenTheStreamIsNotFound() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        RestRequest request = request(Map.of("offset", "5", "max_rows", "10"));
        try {
            List<ActionRequest> executed = new ArrayList<>();
            // the REST handler runs the action through a RestCancellableNodeClient, which needs a cancellable task and a node id
            NodeClient client = new NoOpNodeClient(threadPool) {
                @Override
                public <Request extends ActionRequest, Response extends ActionResponse> Task executeAndReturnTask(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    assertThat(action, equalTo(EsqlStreamGetResultAction.INSTANCE));
                    executed.add(request);
                    listener.onFailure(new ResourceNotFoundException("the-id"));
                    return new CancellableTask(1, "transport", action.name(), "", null, Map.of());
                }

                @Override
                public String getLocalNodeId() {
                    return "node";
                }
            };
            FakeRestChannel channel = new FakeRestChannel(request, true);
            new RestEsqlGetStreamResultAction().handleRequest(request, channel, client);

            assertThat(executed, hasSize(1));
            GetStreamResultRequest get = (GetStreamResultRequest) executed.get(0);
            assertThat(get.streamId(), equalTo("the-id"));
            assertThat(get.offset(), equalTo(5L));
            assertThat(get.maxRows(), equalTo(10L));
            assertThat("the stream is delivered to the response listener", get.streamSubscriber(), notNullValue());
            assertThat(channel.capturedResponse().status(), equalTo(RestStatus.NOT_FOUND));
            String body = RestResponseUtils.getBodyContent(channel.capturedResponse()).utf8ToString();
            assertThat(body, containsString("the-id"));
            assertThat("the body is one NDJSON line, the same as the last line of a stream", body.strip().split("\n").length, equalTo(1));
            assertThat(body, containsString("\"status\":404"));
            assertThat(body, containsString("\"complete\":false"));
            assertThat("a stream that is not found has no rows to read", body, not(containsString("next_offset")));
        } finally {
            request.getHttpChannel().close();
            terminate(threadPool);
        }
    }
}
