/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.cluster.health.ClusterHealthStatus;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.cluster.routing.RoutingNodesHelper;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.common.logging.AccumulatingMockAppender;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.logging.activity.QueryCaptureContext;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.MockSearchService;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ActivityLoggingUtils;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.FailingFieldPlugin;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.parser.EsqlConfig;
import org.elasticsearch.xpack.esql.parser.EsqlParser;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.querylog.EsqlCaptureContext;
import org.elasticsearch.xpack.esql.querylog.EsqlLogProducer;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_LEAF_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_LEAF_NAME_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_LEAF_TYPE_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_NAME_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_OBJECT_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_OBJECT_TYPE_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_TYPE_FIELD;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_FILTER;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_INDICES;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_PARAMS;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_QUERY;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_RESOURCES_CPU;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_RESOURCES_LOAD;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_RESOURCES_PEAK_MEMORY;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_RESOURCES_WAIT;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_RESULT_COUNT;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_SHARDS;
import static org.elasticsearch.test.ActivityLoggingUtils.assertMessageFailure;
import static org.elasticsearch.test.ActivityLoggingUtils.assertMessageSuccess;
import static org.elasticsearch.test.ActivityLoggingUtils.getMessageData;
import static org.elasticsearch.test.ActivityLoggingUtils.getMessageField;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsConstant;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.asyncEsqlQueryRequest;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyArray;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

@ESIntegTestCase.ClusterScope(minNumDataNodes = 2)
public class EsqlQueryLoggingIT extends AbstractEsqlIntegTestCase {
    private static final String SET_SETTINGS = "SET time_zone = \"Europe/Paris\"; SET unmapped_fields = \"NULLIFY\"; ";
    static AccumulatingMockAppender appender;
    static Logger queryLog = LogManager.getLogger(QueryLogging.QUERY_LOGGER_NAME);
    static Level origQueryLogLevel = queryLog.getLevel();

    @BeforeClass
    public static void init() throws IllegalAccessException {
        appender = new AccumulatingMockAppender("trace_appender");
        appender.start();
        Loggers.addAppender(queryLog, appender);

        Loggers.setLevel(queryLog, Level.TRACE);
    }

    @AfterClass
    public static void cleanup() {
        Loggers.removeAppender(queryLog, appender);
        appender.stop();
        Loggers.setLevel(queryLog, origQueryLogLevel);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(FailingFieldPlugin.class);
        return plugins;
    }

    /**
     * Turns the shard routing wait off. {@link #testLoggingPartialShardFailure} stops a node of an index without replicas, so a stale
     * coordinator would wait the full timeout, as long as the request timeout of {@link #run}, for a copy that never comes.
     */
    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(EsqlPlugin.SHARD_ROUTING_WAIT_TIMEOUT.getKey(), TimeValue.ZERO)
            .build();
    }

    @Before
    public void enableLog() {
        ActivityLoggingUtils.enableLoggers();
        appender.reset();
    }

    @After
    public void disableLog() {
        ActivityLoggingUtils.disableLoggers();
    }

    public void testLogging() throws Exception {
        int numDocs1 = setupIndex("index-1", "192.168.0.1");
        int numDocs2 = setupIndex("index-2", "10.0.0.1");

        assertQuery("FROM index-* | LIMIT 0", 0);
        assertQuery("FROM index-* | EVAL ip = to_ip(host) | STATS s = COUNT(*) by ip | KEEP ip | LIMIT 100", 2);
        assertQuery(SET_SETTINGS + "FROM index-* | LIMIT 100", numDocs1 + numDocs2);
        assertFailedQuery(
            SET_SETTINGS + "FROM index-* | EVAL a = count(*) | LIMIT 100",
            "aggregate function [count(*)] not allowed outside STATS command",
            VerificationException.class
        );
    }

    public void testLoggingKibanaContext() {
        setupIndex("index-kibana", "192.168.0.1");
        String opaqueId = "req;kibana:application:dashboards:d;dashboard::d;lens:lnsXY:panel";
        EsqlQueryRequest request = randomBoolean()
            ? syncEsqlQueryRequest("FROM index-kibana | LIMIT 1")
            : asyncEsqlQueryRequest("FROM index-kibana | LIMIT 1").waitForCompletionTimeout(TimeValue.timeValueMinutes(1));
        client().filterWithHeader(Map.of(Task.X_OPAQUE_ID_HTTP_HEADER, opaqueId))
            .execute(EsqlQueryAction.INSTANCE, request)
            .actionGet(30, TimeUnit.SECONDS)
            .close();
        Map<String, String> message = getMessageData(appender.getLastEventAndReset());
        assertThat(message.get(KIBANA_TYPE_FIELD), equalTo("application"));
        assertThat(message.get(KIBANA_NAME_FIELD), equalTo("dashboards"));
        assertThat(message.get(KIBANA_ID_FIELD), equalTo("d"));
        assertThat(message.get(KIBANA_LEAF_TYPE_FIELD), equalTo("lens"));
        assertThat(message.get(KIBANA_LEAF_NAME_FIELD), equalTo("lnsXY"));
        assertThat(message.get(KIBANA_LEAF_ID_FIELD), equalTo("panel"));
        assertThat(message.get(KIBANA_OBJECT_TYPE_FIELD), equalTo("dashboard"));
        assertThat(message.get(KIBANA_OBJECT_ID_FIELD), equalTo("d"));
    }

    public void testAnalyzeOnlyIsNotLogged() throws Exception {
        setupIndex("index-analyze-only", "192.168.0.1");
        var parser = new EsqlParser(new EsqlConfig(new EsqlFunctionRegistry()));
        var inferenceSettings = new InferenceSettings(clusterService().state().metadata().settings());

        String query = "FROM index-analyze-only | LIMIT 1";
        try (var ignored = run(PreparedEsqlQueryRequest.analyzeOnly(parser.parse(query, new QueryParams(), inferenceSettings), query))) {
            assertNull(appender.getLastEventAndReset());
        }
        String failing = "FROM index-analyze-only | KEEP missing";
        expectThrows(
            VerificationException.class,
            () -> run(PreparedEsqlQueryRequest.analyzeOnly(parser.parse(failing, new QueryParams(), inferenceSettings), failing))
        );
        assertNull(appender.getLastEventAndReset());
    }

    /** A request refused before its query has an execution info is logged with just the error. */
    public void testLoggingRefusedRequest() {
        String query = "FROM test | LIMIT 1";
        EsqlQueryRequest request = syncEsqlQueryRequest(query).includeCCSMetadata(true).includeExecutionMetadata(true);
        expectThrows(VerificationException.class, () -> run(request));
        var message = getMessageData(appender.getLastEventAndReset());
        assertMessageFailure(message, EsqlCaptureContext.TYPE, query, VerificationException.class, "include_ccs_metadata");
        assertThat(message, not(hasKey(EsqlLogProducer.DATASETS_FIELD)));
    }

    public void testLoggingParseFailure() {
        String query = SET_SETTINGS + "FROM";
        expectThrows(ParsingException.class, () -> run(query));
        var message = getMessageData(appender.getLastEventAndReset());
        assertMessageFailure(message, EsqlCaptureContext.TYPE, query, ParsingException.class, null);
        assertThat(message.keySet().stream().filter(k -> k.startsWith(EsqlLogProducer.SETTINGS_PREFIX)).toList(), empty());
        assertThat(message, not(hasKey(EsqlLogProducer.TIME_RANGE_FILTER_FROM_FIELD)));
    }

    public void testLoggingFilter() throws Exception {
        int numDocs = setupIndex("index-filter", "192.168.0.1");
        QueryBuilder filter = new TermQueryBuilder("host", "192.168.0.1");
        String query = SET_SETTINGS + "FROM index-filter | LIMIT 100";
        EsqlQueryRequest request = syncEsqlQueryRequest(query).filter(filter);
        assertQuery(request, query, numDocs, filter, "index-filter");
    }

    public void testLoggingRequestedTimeRange() {
        createTimestampIndex();
        // Match Kibana's nested filter shape, and exercise date math using the query's fixed now.
        QueryBuilder filter = new BoolQueryBuilder().filter(new RangeQueryBuilder("@timestamp").gte("now-1h").lte("now"));
        try (var ignored = run(syncEsqlQueryRequest("FROM timestamp-index | LIMIT 1").filter(filter))) {
            var event = appender.getLastEventAndReset();
            Instant from = Instant.parse((String) getMessageField(event, EsqlLogProducer.TIME_RANGE_FILTER_FROM_FIELD));
            Instant to = Instant.parse((String) getMessageField(event, EsqlLogProducer.TIME_RANGE_FILTER_TO_FIELD));
            assertThat(Duration.between(from, to), equalTo(Duration.ofHours(1)));
        }
    }

    /**
     * A query that fails on the shards of a data node logs the peak memory the data node held, which its response reports with the
     * shard failures. Only the data node builds the long strings, for the filter that runs before the field that fails is loaded.
     */
    public void testLoggingFailureOnADataNodeLogsItsPeakMemory() {
        assertFailureOnADataNodeLogsItsPeakMemory(false);
    }

    /**
     * With partial results, the data node reports the failures of its shards with what it did, and the query fails once every
     * shard failed. It still logs the peak memory of the data node.
     */
    public void testLoggingAllShardsFailedLogsThePeakMemoryOfTheDataNode() {
        assertFailureOnADataNodeLogsItsPeakMemory(true);
    }

    private void assertFailureOnADataNodeLogsItsPeakMemory(boolean allowPartialResults) {
        assertAcked(indicesAdmin().prepareCreate("fail-on-data-node").setSettings(indexSettings(1, 0)).setMapping("""
            {
              "runtime": { "fail_me": { "type": "long", "script": { "source": "", "lang": "failing_field" } } },
              "properties": { "foo": { "type": "long" } }
            }"""));
        int docs = between(1, 5);
        for (int d = 0; d < docs; d++) {
            prepareIndex("fail-on-data-node").setSource("foo", d).get();
        }
        indicesAdmin().prepareRefresh("fail-on-data-node").get();
        appender.reset();

        var request = syncEsqlQueryRequest(
            "FROM fail-on-data-node | WHERE LENGTH(REPEAT(foo::keyword, 800000)) == 800000 | KEEP fail_me | LIMIT 100"
        ).allowPartialResults(allowPartialResults);
        Exception e = expectThrows(
            Exception.class,
            () -> internalCluster().coordOnlyNodeClient().execute(EsqlQueryAction.INSTANCE, request).actionGet(TEST_REQUEST_TIMEOUT)
        );
        assertThat(e.getMessage(), equalTo("Accessing failing field"));
        var message = getMessageData(appender.getLastEventAndReset());
        String peak = message.get(QUERY_FIELD_RESOURCES_PEAK_MEMORY);
        assertNotNull("the failed query logs the peak memory of the data node", peak);
        assertThat(Long.parseLong(peak), greaterThanOrEqualTo(800_000L));
    }

    /**
     * A data node whose search contexts all fail to open, after they charged memory, runs no driver. The query still logs the
     * peak memory the contexts charged on the data node.
     */
    public void testLoggingShardsThatFailToOpenLogsWhatTheyCharged() {
        assertShardsThatFailToOpenLogWhatTheyCharged(false);
    }

    /**
     * Like {@link #testLoggingShardsThatFailToOpenLogsWhatTheyCharged}, with partial results, where the query fails once every
     * shard failed.
     */
    public void testLoggingShardsThatFailToOpenWithPartialResultsLogsWhatTheyCharged() {
        assertShardsThatFailToOpenLogWhatTheyCharged(true);
    }

    private void assertShardsThatFailToOpenLogWhatTheyCharged(boolean allowPartialResults) {
        String dataNode = internalCluster().getRandomDataNodeName();
        // the coordinator charges the same breaker when it runs on the data node
        String coordinator = randomValueOtherThan(dataNode, () -> randomFrom(internalCluster().getNodeNames()));
        assertAcked(
            indicesAdmin().prepareCreate("fail-to-open")
                .setSettings(indexSettings(2, 0).put("index.routing.allocation.require._name", dataNode))
                .setMapping("foo", "type=long")
        );
        ensureGreen("fail-to-open");
        for (int d = 0; d < 10; d++) {
            prepareIndex("fail-to-open").setSource("foo", d).get();
        }
        indicesAdmin().prepareRefresh("fail-to-open").get();
        appender.reset();

        long bytes = ByteSizeValue.ofMb(1).getBytes();
        MockSearchService searchService = (MockSearchService) internalCluster().getInstance(SearchService.class, dataNode);
        searchService.setOnCreateSearchContext(context -> {
            if (context.indexShard().shardId().getIndexName().equals("fail-to-open")) {
                context.getSearchExecutionContext().addCircuitBreakerMemory(bytes, "test");
                throw new IllegalStateException("failed to open the shard");
            }
        });
        try {
            // without a node-level reduction, nothing else on the data node holds the query
            var request = syncEsqlQueryRequest("FROM fail-to-open | LIMIT 100").allowPartialResults(allowPartialResults)
                .pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.NODE_LEVEL_REDUCTION.getKey(), false).build()))
                .acceptedPragmaRisks(true);
            Exception e = expectThrows(
                Exception.class,
                () -> internalCluster().client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet(TEST_REQUEST_TIMEOUT)
            );
            assertThat(e.getMessage(), containsString("failed to open the shard"));
        } finally {
            searchService.setOnCreateSearchContext(context -> {});
        }
        var message = getMessageData(appender.getLastEventAndReset());
        String peak = message.get(QUERY_FIELD_RESOURCES_PEAK_MEMORY);
        assertNotNull("the failed query logs the peak memory of the data node", peak);
        assertThat(Long.parseLong(peak), greaterThanOrEqualTo(bytes));
    }

    public void testLoggingRequestedTimeRangeOnFailure() {
        createTimestampIndex();
        var request = syncEsqlQueryRequest("FROM timestamp-index | EVAL value = COUNT(*)").filter(
            new RangeQueryBuilder("@timestamp").gte("2026-01-01T00:00:00Z").lte("2026-01-01T00:15:00Z")
        );
        expectThrows(VerificationException.class, () -> run(request));
        // An inclusive upper bound that is given to the second matches all of that second
        assertRequestedTimeRange(appender.getLastEventAndReset(), "2026-01-01T00:00:00.000Z", "2026-01-01T00:15:00.999Z");
    }

    public void testStreamingLoggingRequestedTimeRange() throws Exception {
        createTimestampIndex();
        var request = syncEsqlQueryRequest("FROM timestamp-index | LIMIT 1").filter(
            new RangeQueryBuilder("@timestamp").gte("2026-01-01T00:00:00Z").lte("2026-01-01T04:00:00Z")
        );
        var subscriber = new StreamQueryTestUtils.CountingStreamSubscriber();
        StreamQueryTestUtils.executeStreamRequest(client(), request, subscriber);
        assertRequestedTimeRange(appender.getLastEventAndReset(), "2026-01-01T00:00:00.000Z", "2026-01-01T04:00:00.999Z");
    }

    public void testLoggingRequestedTimeRangeWithSingleBound() {
        createTimestampIndex();
        // A range in the query itself is logged too, and only the bounds it has.
        try (var ignored = run(syncEsqlQueryRequest("FROM timestamp-index | WHERE @timestamp >= \"2026-01-01T00:00:00Z\" | LIMIT 1"))) {
            assertRequestedTimeRange(appender.getLastEventAndReset(), "2026-01-01T00:00:00.000Z", null);
        }
        try (var ignored = run(syncEsqlQueryRequest("FROM timestamp-index | WHERE @timestamp <= \"2026-01-01T01:00:00Z\" | LIMIT 1"))) {
            assertRequestedTimeRange(appender.getLastEventAndReset(), null, "2026-01-01T01:00:00.000Z");
        }
    }

    public void testLoggingNoRequestedTimeRange() {
        createTimestampIndex();
        // A request filter range with only one bound is not interpreted.
        for (QueryBuilder filter : new QueryBuilder[] { null, new RangeQueryBuilder("@timestamp").gte("now-1h") }) {
            var request = syncEsqlQueryRequest("FROM timestamp-index | LIMIT 1").filter(filter);
            try (var ignored = run(request)) {
                assertRequestedTimeRange(appender.getLastEventAndReset(), null, null);
            }
        }
    }

    private static void assertRequestedTimeRange(LogEvent event, @Nullable String from, @Nullable String to) {
        assertThat(getMessageField(event, EsqlLogProducer.TIME_RANGE_FILTER_FROM_FIELD), equalTo(from));
        assertThat(getMessageField(event, EsqlLogProducer.TIME_RANGE_FILTER_TO_FIELD), equalTo(to));
    }

    private void createTimestampIndex() {
        assertAcked(prepareCreate("timestamp-index").setMapping("@timestamp", "type=date"));
        client().prepareIndex("timestamp-index").setSource("@timestamp", "2026-01-01T00:00:00Z").get();
        refresh("timestamp-index");
        ensureGreen("timestamp-index");
    }

    @SuppressWarnings("unchecked")
    public void testLoggingPositionalParams() throws Exception {
        int numDocs = setupIndex("index-1", "192.168.0.1");
        String query = SET_SETTINGS + "FROM index-1 | WHERE host == ? AND value < ? AND value != ? | LIMIT 100";
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.params(
            new QueryParams(List.of(paramAsConstant(null, "192.168.0.1"), paramAsConstant(null, 1000), paramAsConstant(null, 1000)))
        );
        try (var resp = run(request)) {
            var event = appender.getLastEventAndReset();
            var message = getMessageData(event);
            assertMessageSuccess(message, EsqlCaptureContext.TYPE, query);
            assertSettingsLogged(message, query);
            assertThat(message.get(QUERY_FIELD_RESULT_COUNT), equalTo(Long.toString(numDocs)));
            var params = (Map<String, Object>) getMessageField(event, QUERY_FIELD_PARAMS);
            assertNotNull(params);
            assertThat(params, hasKey(QueryLogging.QUERY_FIELD_PARAM_POSITIONAL));
            var posParams = (List<Object>) params.get(QueryLogging.QUERY_FIELD_PARAM_POSITIONAL);
            assertThat(posParams, hasSize(3));
            assertThat(posParams.get(0), equalTo("192.168.0.1"));
            assertThat(posParams.get(1), equalTo("1000"));
            assertThat(posParams.get(2), equalTo("1000"));
        }
    }

    @SuppressWarnings("unchecked")
    public void testLoggingNamedParams() {
        int numDocs = setupIndex("index-1", "192.168.0.1");
        String query = SET_SETTINGS + "FROM index-1 | WHERE host == ?host_name AND value < ?max_value | LIMIT 100";
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.params(new QueryParams(List.of(paramAsConstant("host_name", "192.168.0.1"), paramAsConstant("max_value", 1000))));
        try (var resp = run(request)) {
            var event = appender.getLastEventAndReset();
            var message = getMessageData(event);
            assertMessageSuccess(message, EsqlCaptureContext.TYPE, query);
            assertSettingsLogged(message, query);
            assertThat(message.get(QUERY_FIELD_RESULT_COUNT), equalTo(Long.toString(numDocs)));
            var params = (Map<String, Object>) getMessageField(event, QUERY_FIELD_PARAMS);
            assertNotNull(params);
            assertThat(params.get("host_name"), equalTo("192.168.0.1"));
            assertThat(params.get("max_value"), equalTo("1000"));
        }
    }

    /**
     * Each resolved view's own settings are logged under one field keyed by view name, apart from the caller's, which
     * stay what the caller set. Every resolved view is logged, with the default for each setting its definition does not
     * SET, and a query that resolves no view has no such field.
     */
    @SuppressWarnings("unchecked")
    public void testLoggingViewSettings() throws Exception {
        int numDocs = setupIndex("logged-view-source", "192.168.0.1");
        createView("nullifying_view", "SET unmapped_fields=\"nullify\"; SET wildcards_match_views=true; FROM logged-view-source");
        createView("plain_view", "FROM logged-view-source");
        createView("outer_view", "FROM plain_view");
        try {
            String query = SET_SETTINGS + "FROM nullifying_view, plain_view | LIMIT 100";
            try (var resp = run(query)) {
                var event = appender.getLastEventAndReset();
                var message = getMessageData(event);
                assertMessageSuccess(message, EsqlCaptureContext.TYPE, query);
                assertSettingsLogged(message, query);
                assertThat(message.get(EsqlLogProducer.SETTINGS_PREFIX + "wildcards_match_views"), equalTo("false"));
                assertThat(message.get(QUERY_FIELD_RESULT_COUNT), equalTo(Long.toString(2L * numDocs)));
                var viewSettings = (Map<String, Object>) getMessageField(event, EsqlLogProducer.VIEW_SETTINGS_FIELD);
                assertThat(
                    viewSettings,
                    equalTo(
                        Map.of(
                            "nullifying_view",
                            Map.of("unmapped_fields", "NULLIFY", "wildcards_match_views", "true", "wildcards_match_datasets", "false"),
                            "plain_view",
                            PLAIN_VIEW_SETTINGS
                        )
                    )
                );
                assertThat(
                    (String[]) getMessageField(event, EsqlLogProducer.VIEWS_FIELD),
                    arrayContaining("nullifying_view", "plain_view")
                );
            }

            try (var resp = run("FROM plain_view | LIMIT 100")) {
                var event = appender.getLastEventAndReset();
                var viewSettings = (Map<String, Object>) getMessageField(event, EsqlLogProducer.VIEW_SETTINGS_FIELD);
                assertThat(viewSettings, equalTo(Map.of("plain_view", PLAIN_VIEW_SETTINGS)));
                assertThat((String[]) getMessageField(event, EsqlLogProducer.VIEWS_FIELD), arrayContaining("plain_view"));
            }

            // a nested view is logged with the view it reads, on the sync and the streaming path
            try (var resp = run("FROM outer_view | LIMIT 100")) {
                var event = appender.getLastEventAndReset();
                assertThat((String[]) getMessageField(event, EsqlLogProducer.VIEWS_FIELD), arrayContaining("outer_view", "plain_view"));
            }
            StreamQueryTestUtils.executeStreamRequest(
                client(),
                syncEsqlQueryRequest("FROM outer_view | LIMIT 100"),
                new StreamQueryTestUtils.CountingStreamSubscriber()
            );
            var streamed = appender.getLastEventAndReset();
            assertThat((String[]) getMessageField(streamed, EsqlLogProducer.VIEWS_FIELD), arrayContaining("outer_view", "plain_view"));

            try (var resp = run("FROM logged-view-source | LIMIT 100")) {
                var event = appender.getLastEventAndReset();
                assertNull(getMessageField(event, EsqlLogProducer.VIEW_SETTINGS_FIELD));
                assertThat((String[]) getMessageField(event, EsqlLogProducer.VIEWS_FIELD), emptyArray());
            }

            // a query rejected after its views resolved still logs them: exemplars do not support views
            if (Build.current().isSnapshot()) {
                expectThrows(VerificationException.class, () -> run("SET exemplars={\"limit\": 10}; FROM plain_view | LIMIT 100"));
                var event = appender.getLastEventAndReset();
                assertThat((String[]) getMessageField(event, EsqlLogProducer.VIEWS_FIELD), arrayContaining("plain_view"));
            }
        } finally {
            client().execute(
                DeleteViewAction.INSTANCE,
                new DeleteViewAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    new String[] { "outer_view", "nullifying_view", "plain_view" }
                )
            ).actionGet(30, TimeUnit.SECONDS);
        }
    }

    private static final Map<String, String> PLAIN_VIEW_SETTINGS = Map.of(
        "unmapped_fields",
        "DEFAULT",
        "wildcards_match_views",
        "false",
        "wildcards_match_datasets",
        "false"
    );

    private void createView(String viewName, String query) {
        assertAcked(
            client().execute(
                PutViewAction.INSTANCE,
                new PutViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new View(viewName, query, null, false))
            ).actionGet(30, TimeUnit.SECONDS)
        );
    }

    private static void assertSettingsLogged(Map<String, String> message, String query) {
        boolean set = query.startsWith(SET_SETTINGS);
        assertThat(message.get(EsqlLogProducer.SETTINGS_PREFIX + "time_zone"), equalTo(set ? "Europe/Paris" : "Z"));
        assertThat(message.get(EsqlLogProducer.SETTINGS_PREFIX + "unmapped_fields"), equalTo(set ? "NULLIFY" : "DEFAULT"));
    }

    private void assertQuery(String query, long hits) {
        assertQuery(syncEsqlQueryRequest(query), query, hits, null, "index-*");
    }

    private void assertQuery(EsqlQueryRequest request, String query, long hits, QueryBuilder filter, String expectedIndices) {
        try (var resp = run(request)) {
            var message = getMessageData(appender.getLastEventAndReset());
            // When the request was randomly promoted to a PreparedEsqlQueryRequest the logged
            // query will be the plan representation rather than the original query string.
            var loggedQuery = message.get(QUERY_FIELD_QUERY);
            assertMessageSuccess(message, EsqlCaptureContext.TYPE, query);
            assertSettingsLogged(message, query);
            if (hits > 0) {
                // Zero hits may mean no shards were used, so we can't assert that
                assertThat(Integer.valueOf(message.get(QUERY_FIELD_SHARDS + "successful")), greaterThanOrEqualTo(1));
            }
            assertThat(Integer.valueOf(message.getOrDefault(QUERY_FIELD_SHARDS + "skipped", "0")), greaterThanOrEqualTo(0));
            assertThat(message.getOrDefault(QUERY_FIELD_SHARDS + "failed", "0"), equalTo("0"));

            // Create empty EsqlQueryProfile just to get the markers
            EsqlQueryProfile profile = new EsqlQueryProfile();

            for (var marker : profile.timeSpanMarkers()) {
                String tookKey = EsqlLogProducer.PROFILE_PREFIX + marker.name() + ".took";
                assertTrue("Expected profile field present: " + tookKey, message.containsKey(tookKey));
            }
            // Query-level rollup counters surfaced from the response root. Present on every success
            // path; for Lucene-only queries (this IT) the external-source-specific counters
            // (rows_emitted / bytes_read / read_nanos) are zero because no operator overrode the
            // corresponding Operator.Status defaults.
            for (String key : new String[] {
                "documents_found",
                "values_loaded",
                "rows_emitted",
                "bytes_read",
                "read_nanos",
                "read_cpu_nanos",
                "cpu_nanos",
                "driver_nanos" }) {
                String fullKey = EsqlLogProducer.PROFILE_PREFIX + key;
                assertTrue("Expected rollup field present: " + fullKey, message.containsKey(fullKey));
            }
            for (String key : new String[] {
                QUERY_FIELD_RESOURCES_LOAD,
                QUERY_FIELD_RESOURCES_CPU,
                QUERY_FIELD_RESOURCES_WAIT,
                QUERY_FIELD_RESOURCES_PEAK_MEMORY }) {
                assertTrue("Expected resource field present: " + key, message.containsKey(key));
            }
            assertPlanningAndSplitDiscoveryLogged(message);
            if (hits > 0) {
                // the drivers that read the shards charged them
                assertThat(Long.parseLong(message.get(QUERY_FIELD_RESOURCES_LOAD)), greaterThan(0L));
                // and allocated their pages through the query's breaker
                assertThat(Long.parseLong(message.get(QUERY_FIELD_RESOURCES_PEAK_MEMORY)), greaterThan(0L));
            }
            assertThat(message.get(QUERY_FIELD_RESULT_COUNT), equalTo(Long.toString(hits)));
            if (filter != null) {
                assertThat(
                    message.get(QUERY_FIELD_FILTER),
                    equalTo(QueryCaptureContext.filterToLogString(filter, ToXContent.EMPTY_PARAMS).get())
                );
            } else {
                assertNull(message.get(QUERY_FIELD_FILTER));
            }
            assertThat(message.get(QUERY_FIELD_INDICES), equalTo(expectedIndices));
        }
    }

    private void assertFailedQuery(String query, String expectedMessage, Class<? extends Throwable> expectedException) {
        expectThrows(VerificationException.class, () -> run(query));
        var message = getMessageData(appender.getLastEventAndReset());
        assertMessageFailure(message, EsqlCaptureContext.TYPE, query, expectedException, expectedMessage);
        assertSettingsLogged(message, query);
        assertWorkBeforeFailureLogged(message);
    }

    /** What a query that failed did before it failed. */
    private static void assertWorkBeforeFailureLogged(Map<String, String> message) {
        assertThat(message, hasKey(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.PLANNING_CPU));
        assertThat(message, hasKey(EsqlLogProducer.PROFILE_PREFIX + "cpu_nanos"));
        assertThat(message, hasKey(EsqlLogProducer.DATASETS_FIELD));
    }

    private int setupIndex(String name, String prefix) {
        int numDocs = randomIntBetween(1, 15);
        int numShards = internalCluster().numDataNodes() + 2;
        assertAcked(
            client().admin().indices().prepareCreate(name).setMapping("host", "type=keyword").setSettings(indexSettings(numShards, 0))
        );
        for (int i = 0; i < numDocs; i++) {
            client().prepareIndex(name).setSource("host", prefix, "value", i).get();
        }
        client().admin().indices().prepareRefresh(name).get();
        ensureGreen(name);
        return numDocs;
    }

    /**
     * When the request succeeds with partial results (some shards fail), the activity log records
     * shards.successful and shards.failed from EsqlCaptureContext.shardInfo().
     */
    public void testLoggingPartialShardFailure() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        setupIndex("esql_partial_test", "1.1.1.1");
        internalCluster().stopRandomDataNode();
        clusterAdmin().prepareHealth(TEST_REQUEST_TIMEOUT).setWaitForStatus(ClusterHealthStatus.RED).get();
        assertBusy(() -> {
            var state = clusterAdmin().prepareState(TEST_REQUEST_TIMEOUT).get().getState();
            assertFalse(
                "expected some unassigned shards",
                RoutingNodesHelper.shardsWithState(state.getRoutingNodes(), ShardRoutingState.UNASSIGNED).isEmpty()
            );
        });

        var query = SET_SETTINGS + "FROM esql_partial_test | LIMIT 100";
        EsqlQueryRequest request = syncEsqlQueryRequest(query).allowPartialResults(true);
        try (var resp = run(request)) {
            EsqlExecutionInfo.Cluster local = resp.getExecutionInfo().getCluster(RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY);
            assertThat(local.getFailedShards(), greaterThanOrEqualTo(1));
            assertThat(local.getSuccessfulShards(), greaterThanOrEqualTo(1));
        }
        var event = appender.getLastEventAndReset();
        assertNotNull(event);
        var message = getMessageData(event);
        assertMessageSuccess(message, EsqlCaptureContext.TYPE, query);
        assertSettingsLogged(message, query);
        assertThat(Integer.valueOf(message.get(QUERY_FIELD_SHARDS + "successful")), greaterThanOrEqualTo(1));
        assertThat(Integer.valueOf(message.getOrDefault(QUERY_FIELD_SHARDS + "skipped", "0")), equalTo(0));
        assertThat(Integer.valueOf(message.get(QUERY_FIELD_SHARDS + "failed")), greaterThanOrEqualTo(1));
        assertThat(message.get(QUERY_FIELD_INDICES), equalTo("esql_partial_test"));
    }

    @Override
    public EsqlQueryResponse run(EsqlQueryRequest request, TimeValue timeout) {
        try {
            return client().execute(EsqlQueryAction.INSTANCE, request).actionGet(timeout);
        } catch (ElasticsearchTimeoutException e) {
            throw new AssertionError("timeout", e);
        }
    }

    public void testStreamingLogging() throws Exception {
        int numDocs1 = setupIndex("stream-index-1", "192.168.0.1");
        int numDocs2 = setupIndex("stream-index-2", "10.0.0.1");

        assertStreamQuery("FROM stream-index-* | LIMIT 0", 0);
        assertStreamQuery(SET_SETTINGS + "FROM stream-index-* | EVAL ip = to_ip(host) | STATS s = COUNT(*) by ip | KEEP ip | LIMIT 100", 2);
        assertStreamQuery(SET_SETTINGS + "FROM stream-index-* | LIMIT 100", numDocs1 + numDocs2);
    }

    public void testStreamingLoggingFilter() throws Exception {
        int numDocs = setupIndex("stream-filter-index", "192.168.0.1");
        QueryBuilder filter = new TermQueryBuilder("host", "192.168.0.1");
        EsqlQueryRequest source = syncEsqlQueryRequest("FROM stream-filter-index | LIMIT 100").filter(filter);
        assertStreamQuery(source, "FROM stream-filter-index | LIMIT 100", numDocs, filter, "stream-filter-index");
    }

    @SuppressWarnings("unchecked")
    public void testStreamingLoggingPositionalParams() throws Exception {
        int numDocs = setupIndex("stream-params-index", "192.168.0.1");
        String query = "FROM stream-params-index | WHERE host == ? AND value < ? AND value != ? | LIMIT 100";
        EsqlQueryRequest source = syncEsqlQueryRequest(query);
        source.params(
            new QueryParams(List.of(paramAsConstant(null, "192.168.0.1"), paramAsConstant(null, 1000), paramAsConstant(null, 1000)))
        );
        StreamQueryTestUtils.CountingStreamSubscriber subscriber = new StreamQueryTestUtils.CountingStreamSubscriber();
        StreamQueryTestUtils.executeStreamRequest(client(), source, subscriber);

        var event = appender.getLastEventAndReset();
        var message = getMessageData(event);
        assertMessageSuccess(message, EsqlCaptureContext.TYPE, query);
        assertSettingsLogged(message, query);
        assertThat(message.get(QUERY_FIELD_RESULT_COUNT), equalTo(Long.toString(numDocs)));
        var params = (Map<String, Object>) getMessageField(event, QUERY_FIELD_PARAMS);
        assertNotNull(params);
        assertThat(params, hasKey(QueryLogging.QUERY_FIELD_PARAM_POSITIONAL));
        var posParams = (List<Object>) params.get(QueryLogging.QUERY_FIELD_PARAM_POSITIONAL);
        assertThat(posParams, hasSize(3));
        assertThat(posParams.get(0), equalTo("192.168.0.1"));
        assertThat(posParams.get(1), equalTo("1000"));
        assertThat(posParams.get(2), equalTo("1000"));
    }

    @SuppressWarnings("unchecked")
    public void testStreamingLoggingNamedParams() throws Exception {
        int numDocs = setupIndex("stream-named-index", "192.168.0.1");
        String query = "FROM stream-named-index | WHERE host == ?host_name AND value < ?max_value | LIMIT 100";
        EsqlQueryRequest source = syncEsqlQueryRequest(query);
        source.params(new QueryParams(List.of(paramAsConstant("host_name", "192.168.0.1"), paramAsConstant("max_value", 1000))));

        StreamQueryTestUtils.CountingStreamSubscriber subscriber = new StreamQueryTestUtils.CountingStreamSubscriber();
        StreamQueryTestUtils.executeStreamRequest(client(), source, subscriber);

        var event = appender.getLastEventAndReset();
        var message = getMessageData(event);
        assertMessageSuccess(message, EsqlCaptureContext.TYPE, query);
        assertSettingsLogged(message, query);
        assertThat(message.get(QUERY_FIELD_RESULT_COUNT), equalTo(Long.toString(numDocs)));
        var params = (Map<String, Object>) getMessageField(event, QUERY_FIELD_PARAMS);
        assertNotNull(params);
        assertThat(params.get("host_name"), equalTo("192.168.0.1"));
        assertThat(params.get("max_value"), equalTo("1000"));
    }

    public void testStreamingLoggingFailure() throws Exception {
        setupIndex("stream-fail-index", "192.168.0.1");
        String query = SET_SETTINGS + "FROM stream-fail-index | EVAL a = count(*) | LIMIT 100";

        EsqlQueryRequest source = syncEsqlQueryRequest(query);
        StreamQueryTestUtils.CountingStreamSubscriber subscriber = new StreamQueryTestUtils.CountingStreamSubscriber();
        expectThrows(Exception.class, () -> StreamQueryTestUtils.executeStreamRequest(client(), source, subscriber));

        var event = appender.getLastEventAndReset();
        assertNotNull("expected a query-log failure event", event);
        var message = getMessageData(event);
        assertMessageFailure(message, EsqlCaptureContext.TYPE, query, VerificationException.class, "count(*)");
        assertSettingsLogged(message, query);
        assertWorkBeforeFailureLogged(message);
    }

    private void assertStreamQuery(String query, long expectedHits) throws Exception {
        assertStreamQuery(syncEsqlQueryRequest(query), query, expectedHits, null, null);
    }

    private void assertStreamQuery(EsqlQueryRequest source, String query, long expectedHits, QueryBuilder filter, String expectedIndices)
        throws Exception {
        StreamQueryTestUtils.CountingStreamSubscriber subscriber = new StreamQueryTestUtils.CountingStreamSubscriber();
        StreamQueryTestUtils.executeStreamRequest(client(), source, subscriber);

        var event = appender.getLastEventAndReset();
        assertNotNull("expected a query-log event for the streaming query", event);
        var message = getMessageData(event);
        assertMessageSuccess(message, EsqlCaptureContext.TYPE, query);
        assertSettingsLogged(message, query);
        assertThat(message.get(QUERY_FIELD_RESULT_COUNT), equalTo(Long.toString(expectedHits)));
        if (expectedHits > 0) {
            assertThat(subscriber.rowCount.get(), greaterThan(0));
            assertThat(Long.parseLong(message.get(QUERY_FIELD_RESULT_COUNT)), equalTo((long) subscriber.rowCount.get()));
        }
        if (expectedIndices != null) {
            assertThat(message.get(QUERY_FIELD_INDICES), equalTo(expectedIndices));
        } else {
            assertNotNull(message.get(QUERY_FIELD_INDICES));
        }
        if (filter != null) {
            assertThat(
                message.get(QUERY_FIELD_FILTER),
                equalTo(QueryCaptureContext.filterToLogString(filter, ToXContent.EMPTY_PARAMS).get())
            );
        } else {
            assertNull(message.get(QUERY_FIELD_FILTER));
        }

        for (String key : new String[] {
            "documents_found",
            "values_loaded",
            "rows_emitted",
            "bytes_read",
            "read_nanos",
            "cpu_nanos",
            "driver_nanos" }) {
            String fullKey = EsqlLogProducer.PROFILE_PREFIX + key;
            assertTrue("Expected rollup field present: " + fullKey, message.containsKey(fullKey));
        }
        for (String key : new String[] {
            QUERY_FIELD_RESOURCES_LOAD,
            QUERY_FIELD_RESOURCES_CPU,
            QUERY_FIELD_RESOURCES_WAIT,
            QUERY_FIELD_RESOURCES_PEAK_MEMORY }) {
            assertTrue("Expected resource field present: " + key, message.containsKey(key));
        }
        assertPlanningAndSplitDiscoveryLogged(message);
    }

    /** Planning CPU is always logged; an index-only query discovers no splits, so it logs no split discovery. */
    private static void assertPlanningAndSplitDiscoveryLogged(Map<String, String> message) {
        assertThat(message, hasKey(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.PLANNING_CPU));
        assertNull(message.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY));
        assertNull(message.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY_CPU));
    }
}
