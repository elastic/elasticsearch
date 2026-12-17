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
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpNodeClient;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.telemetry.DirectClient;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class RestEsqlStreamQueryActionTests extends ESTestCase {

    private ThreadPool threadPool;
    private ClusterService clusterService;
    private RestEsqlStreamQueryAction handler;

    @Before
    public void setUpHandler() {
        threadPool = new TestThreadPool(getTestName());
        clusterService = clusterServiceWith(Settings.EMPTY);
        handler = handlerOn(clusterService);
    }

    private ClusterService clusterServiceWith(Settings settings) {
        Set<Setting<?>> registered = new HashSet<>(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        registered.add(RestEsqlStreamQueryAction.STREAM_DEFAULT_KEEP_ALIVE_SETTING);
        registered.add(RestEsqlStreamQueryAction.STREAM_MAX_KEEP_ALIVE_SETTING);
        return ClusterServiceUtils.createClusterService(threadPool, new ClusterSettings(settings, registered));
    }

    private static RestEsqlStreamQueryAction handlerOn(ClusterService clusterService) {
        return handlerOn(clusterService, () -> true);
    }

    private static RestEsqlStreamQueryAction handlerOn(ClusterService clusterService, BooleanSupplier batchIndexingSupported) {
        return new RestEsqlStreamQueryAction(
            new EsqlCapabilities.Builder(false).build(),
            batchIndexingSupported,
            null,
            null,
            null,
            clusterService,
            StreamMetrics.NOOP
        );
    }

    @After
    public void tearDownHandler() {
        clusterService.close();
        terminate(threadPool);
    }

    public void testRoute() {
        assertThat(handler.getName(), equalTo("esql_stream_query"));
        assertThat(handler.routes().size(), equalTo(1));
        assertThat(handler.routes().get(0).getMethod(), equalTo(RestRequest.Method.POST));
        assertThat(handler.routes().get(0).getPath(), equalTo("/_query/stream"));
    }

    public void testResponseParams() {
        assertThat(handler.responseParams(), hasItems("format", "header", "drop_null_columns"));
        assertThat("batch_size is not part of the stream API", handler.responseParams(), not(hasItems("batch_size")));
        assertThat("streaming is not a parameter of the stream API", handler.responseParams(), not(hasItems("streaming")));
        assertThat("delimiter does not apply to NDJSON", handler.responseParams(), not(hasItems("delimiter")));
    }

    public void testColumnarRejected() {
        EsqlQueryRequest esqlRequest = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx");
        esqlRequest.columnar(true);
        expectThrows(IllegalArgumentException.class, containsString("columnar"), () -> {
            RestRequest request = requestWithParams(Map.of());
            RestEsqlStreamQueryAction.streamingChannelConsumer(
                esqlRequest,
                StreamOptions.NONE,
                null,
                request,
                null,
                null,
                null,
                null,
                StreamMetrics.NOOP
            );
        });
    }

    public void testStreamQueryCarriesTheClientOfTheRequest() throws Exception {
        String userAgent = "curl/8.7.1";
        RestRequest request = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withHeaders(
            new HashMap<>(Map.of("User-Agent", List.of(userAgent)))
        ).withContent(new BytesArray("{\"query\": \"FROM idx\"}"), XContentType.JSON).build();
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
        RestEsqlStreamQueryAction handlerWithProject = new RestEsqlStreamQueryAction(
            new EsqlCapabilities.Builder(false).build(),
            () -> true,
            null,
            null,
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            clusterService,
            StreamMetrics.NOOP
        );

        handlerWithProject.handleRequest(request, new FakeRestChannel(request, true), client);

        assertThat(((EsqlQueryRequest) executed.get()).directClient(), equalTo(DirectClient.CURL));
    }

    public void testFormatMustBeNdjson() {
        EsqlQueryRequest esqlRequest = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx");
        expectThrows(IllegalArgumentException.class, allOf(containsString("ndjson"), containsString("csv")), () -> {
            RestRequest request = requestWithParams(Map.of("format", "csv"));
            RestEsqlStreamQueryAction.streamingChannelConsumer(
                esqlRequest,
                StreamOptions.NONE,
                null,
                request,
                null,
                null,
                null,
                null,
                StreamMetrics.NOOP
            );
        });
    }

    /**
     * Drives the real {@link org.elasticsearch.rest.BaseRestHandler#handleRequest}, which rejects any parameter that is still
     * unconsumed once {@code prepareRequest} returns, before it runs the channel consumer (so no client is needed). The message says
     * {@code parameter} when exactly one is unrecognized and {@code parameters} when there are several, so the singular wording
     * shows that {@code format} and {@code header} were consumed.
     */
    public void testUnrecognizedParametersAreRejected() {
        for (String unrecognized : new String[] { "batch_size", "streaming", "delimiter" }) {
            RestRequest request = requestWithQuery(Map.of("format", "ndjson", "header", "present", unrecognized, "x"));
            expectThrows(
                IllegalArgumentException.class,
                containsString("contains unrecognized parameter: [" + unrecognized + "]"),
                () -> handler.handleRequest(request, new FakeRestChannel(request, true), null)
            );
        }
    }

    public void testAllowPartialResultsParameterIsApplied() {
        boolean allowPartial = randomBoolean();
        EsqlQueryRequest esqlRequest = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx");
        Map<String, String> params = Map.of("allow_partial_results", "" + allowPartial);
        RestRequest request = requestWithParams(params);
        RestEsqlStreamQueryAction.streamingChannelConsumer(
            esqlRequest,
            StreamOptions.NONE,
            null,
            request,
            null,
            null,
            null,
            null,
            StreamMetrics.NOOP
        );
        assertThat(esqlRequest.allowPartialResults(), equalTo(allowPartial));
    }

    public void testFormatAndAcceptDefaultToNdjson() {
        RestEsqlStreamQueryAction.validateFormat(null, null);
        RestEsqlStreamQueryAction.validateFormat("ndjson", null);
        RestEsqlStreamQueryAction.validateFormat("NDJSON", null);
        RestEsqlStreamQueryAction.validateFormat(null, "");
        RestEsqlStreamQueryAction.validateFormat(null, "  ");
    }

    public void testAcceptHeaderThatAllowsNdjson() {
        RestEsqlStreamQueryAction.validateFormat(null, "application/x-ndjson");
        RestEsqlStreamQueryAction.validateFormat(null, "*/*");
        RestEsqlStreamQueryAction.validateFormat(null, "application/*");
        RestEsqlStreamQueryAction.validateFormat(null, "application/x-ndjson; charset=utf-8");
        RestEsqlStreamQueryAction.validateFormat(null, "text/csv, application/x-ndjson;q=0.9");
        RestEsqlStreamQueryAction.validateFormat(null, "application/vnd.elasticsearch+x-ndjson;compatible-with=9");
        RestEsqlStreamQueryAction.validateFormat(null, "application/vnd.elasticsearch+x-ndjson; compatible-with=8");
        RestEsqlStreamQueryAction.validateFormat(null, "Application/X-NDJSON");
        RestEsqlStreamQueryAction.validateFormat(null, "APPLICATION/*");
        RestEsqlStreamQueryAction.validateFormat(null, "text/csv, Application/X-Ndjson;q=0.9");
        RestEsqlStreamQueryAction.validateFormat(null, "Application/Vnd.Elasticsearch+X-NDJSON;compatible-with=9");
        RestEsqlStreamQueryAction.validateFormat(null, "*/*;q=0, application/x-ndjson");
        RestEsqlStreamQueryAction.validateFormat(null, "application/*;q=0, application/x-ndjson;q=0.5");
        RestEsqlStreamQueryAction.validateFormat(null, "application/x-ndjson;q=0.001");
        RestEsqlStreamQueryAction.validateFormat(null, "application/x-ndjson; Q=1");
        RestEsqlStreamQueryAction.validateFormat(
            null,
            "application/x-ndjson;q=0, application/vnd.elasticsearch+x-ndjson;compatible-with=9"
        );
    }

    public void testAcceptHeaderThatDoesNotAllowNdjson() {
        for (String accept : new String[] {
            "text/csv",
            "Text/CSV",
            "application/json",
            "application/vnd.apache.arrow.stream",
            "text/*",
            "application/vnd.elasticsearch+json;compatible-with=9",
            "application/x-ndjson;q=0",
            "application/x-ndjson; q=0.0",
            "application/json, */*;q=0",
            "application/x-ndjson;q=0, */*",
            "application/*;q=0",
            "application/vnd.elasticsearch+x-ndjson;compatible-with=9;q=0" }) {
            expectThrows(
                IllegalArgumentException.class,
                allOf(containsString("application/x-ndjson"), containsString(accept)),
                () -> RestEsqlStreamQueryAction.validateFormat(null, accept)
            );
        }
    }

    public void testAcceptHeaderWithMalformedQuality() {
        for (String accept : new String[] { "application/x-ndjson;q=abc", "application/x-ndjson;q=2" }) {
            expectThrows(IllegalArgumentException.class, () -> RestEsqlStreamQueryAction.validateFormat(null, accept));
        }
    }

    private static RequestXContent.ParsedStreamRequest parseStream(String json) throws IOException {
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            return RequestXContent.parseStream(parser);
        }
    }

    public void testNoLimitsByDefault() throws IOException {
        assertThat(parseStream("{\"query\": \"FROM idx\"}").options(), sameInstance(StreamOptions.NONE));
        assertThat(parseStream("{\"query\": \"FROM idx\", \"store\": \"none\"}").options(), sameInstance(StreamOptions.NONE));
    }

    public void testLimitsAreParsed() throws IOException {
        RequestXContent.ParsedStreamRequest parsed = parseStream(
            "{\"query\": \"FROM idx\", \"max_rows\": 10, \"max_bytes\": \"1kb\", \"store\": \"none\"}"
        );
        assertThat(parsed.request().query(), equalTo("FROM idx"));
        assertThat(parsed.options(), equalTo(new StreamOptions(StreamOptions.Store.NONE, 10, 1024)));
    }

    public void testKeepAliveIsParsed() throws IOException {
        assertThat(
            parseStream("{\"query\": \"FROM idx\", \"keep_alive\": \"2h\"}").request().keepAlive(),
            equalTo(TimeValue.timeValueHours(2))
        );
        assertNull(parseStream("{\"query\": \"FROM idx\"}").request().keepAlive());
    }

    public void testStoreIsKeptInTheOptions() throws IOException {
        assertThat(
            parseStream("{\"query\": \"FROM idx\", \"store\": \"none\", \"max_rows\": 10}").options().store(),
            equalTo(StreamOptions.Store.NONE)
        );
        assertThat(parseStream("{\"query\": \"FROM idx\", \"max_rows\": 10}").options().store(), equalTo(StreamOptions.Store.NONE));
    }

    public void testEachLimitCanBeSetOnItsOwn() throws IOException {
        assertThat(
            parseStream("{\"query\": \"FROM idx\", \"max_rows\": 0}").options(),
            equalTo(new StreamOptions(StreamOptions.Store.NONE, 0, StreamOptions.NO_LIMIT))
        );
        assertThat(
            parseStream("{\"query\": \"FROM idx\", \"max_bytes\": \"1mb\"}").options(),
            equalTo(new StreamOptions(StreamOptions.Store.NONE, StreamOptions.NO_LIMIT, 1024 * 1024))
        );
    }

    public void testMaxBytesAsANumberIsABytesCount() throws IOException {
        assertThat(
            parseStream("{\"query\": \"FROM idx\", \"max_bytes\": 2048}").options(),
            equalTo(new StreamOptions(StreamOptions.Store.NONE, StreamOptions.NO_LIMIT, 2048))
        );
    }

    public void testValidStoreValuesAreAccepted() throws IOException {
        for (StreamOptions.Store store : StreamOptions.Store.values()) {
            String body = "{\"query\": \"FROM idx\", \"store\": \"" + store + "\"}";
            if (store == StreamOptions.Store.NONE || EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled()) {
                assertThat(parseStream(body).options().store(), equalTo(store));
            } else {
                expectThrows(XContentParseException.class, () -> parseStream(body));
            }
        }
    }

    public void testStoreIsRejectedWhenBatchIndexingIsNotSupported() {
        assumeTrue("the stored modes need the feature flag", EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
        RestEsqlStreamQueryAction unsupported = handlerOn(clusterService, () -> false);
        StreamOptions.Store store = randomFrom(StreamOptions.Store.OVERFLOW, StreamOptions.Store.ALL);
        RestRequest request = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(
            new BytesArray("{\"query\": \"FROM idx\", \"store\": \"" + store + "\"}"),
            XContentType.JSON
        ).build();

        expectThrows(
            IllegalArgumentException.class,
            equalTo("[store] set to [" + store + "] requires batch indexing"),
            () -> unsupported.handleRequest(request, new FakeRestChannel(request, true), null)
        );
    }

    public void testKeepAliveAboveTheMaximumIsRejected() throws IOException {
        assumeTrue("the stored modes need the feature flag", EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
        Settings settings = Settings.builder().put(RestEsqlStreamQueryAction.STREAM_MAX_KEEP_ALIVE_SETTING.getKey(), "2h").build();
        try (ClusterService configured = clusterServiceWith(settings)) {
            RestEsqlStreamQueryAction bounded = handlerOn(configured);
            StreamOptions.Store store = randomFrom(StreamOptions.Store.OVERFLOW, StreamOptions.Store.ALL);

            assertNotNull(bounded.prepareRequest(storedRequest(store, "2h"), null));
            expectThrows(
                IllegalArgumentException.class,
                containsString("Keep alive for request (3h) is too large"),
                () -> bounded.prepareRequest(storedRequest(store, "3h"), null)
            );
        }
    }

    public void testKeepAliveIsNotLimitedByDefault() throws IOException {
        assumeTrue("the stored modes need the feature flag", EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
        StreamOptions.Store store = randomFrom(StreamOptions.Store.OVERFLOW, StreamOptions.Store.ALL);
        assertNotNull(handler.prepareRequest(storedRequest(store, "30d"), null));
    }

    public void testDefaultKeepAliveMustNotExceedTheMaximum() {
        Settings settings = Settings.builder()
            .put(RestEsqlStreamQueryAction.STREAM_DEFAULT_KEEP_ALIVE_SETTING.getKey(), "2h")
            .put(RestEsqlStreamQueryAction.STREAM_MAX_KEEP_ALIVE_SETTING.getKey(), "1h")
            .build();
        expectThrows(
            IllegalArgumentException.class,
            containsString("must not exceed"),
            () -> RestEsqlStreamQueryAction.STREAM_DEFAULT_KEEP_ALIVE_SETTING.get(settings)
        );
    }

    public void testKeepAliveIsRejectedWhenNothingIsStored() {
        RestRequest request = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(
            new BytesArray("{\"query\": \"FROM idx\", \"keep_alive\": \"2h\"}"),
            XContentType.JSON
        ).build();

        expectThrows(
            IllegalArgumentException.class,
            equalTo("[keep_alive] requires [store] to be [overflow] or [all]"),
            () -> handler.handleRequest(request, new FakeRestChannel(request, true), null)
        );
    }

    private static RestRequest storedRequest(StreamOptions.Store store, String keepAlive) {
        return new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(
            new BytesArray("{\"query\": \"FROM idx\", \"store\": \"" + store + "\", \"keep_alive\": \"" + keepAlive + "\"}"),
            XContentType.JSON
        ).build();
    }

    public void testUnknownStoreIsRejected() {
        XContentParseException e = expectThrows(
            XContentParseException.class,
            () -> parseStream("{\"query\": \"FROM idx\", \"store\": \"bogus\"}")
        );
        String accepted = EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled() ? "[none, overflow, all]" : "[none]";
        assertThat(e.getCause().getMessage(), equalTo("[store] must be one of " + accepted + ", got [bogus]"));
    }

    public void testInvalidLimitsAreRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> parseStream("{\"query\": \"FROM idx\", \"max_rows\": -1}")
        );
        assertThat(e.getMessage(), equalTo("[max_rows] must be greater than or equal to 0, got [-1]"));

        for (int maxBytes : new int[] { 0, -1 }) {
            e = expectThrows(
                IllegalArgumentException.class,
                () -> parseStream("{\"query\": \"FROM idx\", \"max_bytes\": " + maxBytes + "}")
            );
            assertThat(e.getMessage(), equalTo("[max_bytes] must be greater than 0, got [" + maxBytes + "]"));
        }
    }

    public void testFractionalLimitsAreRejected() {
        for (String field : new String[] { "max_rows", "max_bytes" }) {
            double fraction = field.equals("max_rows") ? 2.9 : 1.5;
            XContentParseException e = expectThrows(
                XContentParseException.class,
                () -> parseStream("{\"query\": \"FROM idx\", \"" + field + "\": " + fraction + "}")
            );
            assertThat(e.getMessage(), containsString("failed to parse field [" + field + "]"));
            assertThat(e.getCause().getMessage(), containsString("cannot be converted to Long without data loss"));
        }
    }

    public void testWholeNumberWrittenAsDecimalIsAccepted() throws IOException {
        assertThat(
            parseStream("{\"query\": \"FROM idx\", \"max_rows\": 2.0}").options(),
            equalTo(new StreamOptions(StreamOptions.Store.NONE, 2, StreamOptions.NO_LIMIT))
        );
    }

    public void testMaxRowsAsAStringIsRejected() {
        XContentParseException e = expectThrows(
            XContentParseException.class,
            () -> parseStream("{\"query\": \"FROM idx\", \"max_rows\": \"10\"}")
        );
        assertThat(e.getMessage(), containsString("failed to parse field [max_rows]"));
        assertThat(e.getCause().getMessage(), containsString("Long value passed as String"));
    }

    public void testMaxBytesStringWithoutUnitIsRejected() {
        XContentParseException e = expectThrows(
            XContentParseException.class,
            () -> parseStream("{\"query\": \"FROM idx\", \"max_bytes\": \"1024\"}")
        );
        assertThat(e.getMessage(), containsString("failed to parse field [max_bytes]"));
        assertThat(e.getCause().getMessage(), containsString("unit is missing or unrecognized"));
    }

    public void testRowLimitIsReachedAtTheLimit() {
        StreamOptions options = new StreamOptions(StreamOptions.Store.NONE, 3, StreamOptions.NO_LIMIT);
        assertFalse(options.reached(2, 1_000_000));
        assertTrue(options.reached(3, 0));
        assertTrue(options.reached(4, 0));
        assertTrue(
            "max_rows 0 is reached before any row",
            new StreamOptions(StreamOptions.Store.NONE, 0, StreamOptions.NO_LIMIT).reached(0, 0)
        );
    }

    public void testByteLimitIsReachedAtTheLimitButNeverBeforeTheFirstRow() {
        StreamOptions options = new StreamOptions(StreamOptions.Store.NONE, StreamOptions.NO_LIMIT, 100);
        assertFalse("the first row is always written, even when the columns line already fills the limit", options.reached(0, 1_000));
        assertFalse(options.reached(1, 99));
        assertTrue(options.reached(1, 100));
        assertTrue(options.reached(5, 101));
    }

    public void testNoLimitsAreNeverReached() {
        assertFalse(StreamOptions.NONE.reached(0, 0));
        assertFalse(StreamOptions.NONE.reached(Long.MAX_VALUE, Long.MAX_VALUE));
    }

    private static RestRequest requestWithParams(Map<String, String> params) {
        return new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withParams(new HashMap<>(params)).build();
    }

    private static RestRequest requestWithQuery(Map<String, String> params) {
        return new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withParams(new HashMap<>(params))
            .withContent(new BytesArray("{\"query\": \"FROM idx\"}"), XContentType.JSON)
            .build();
    }
}
