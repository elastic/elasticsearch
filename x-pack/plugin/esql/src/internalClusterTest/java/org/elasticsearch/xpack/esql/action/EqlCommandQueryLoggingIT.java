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
import org.elasticsearch.Build;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.logging.AccumulatingMockAppender;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ActivityLoggingUtils;
import org.elasticsearch.xpack.eql.logging.EqlCaptureContext;
import org.elasticsearch.xpack.eql.plugin.EqlPlugin;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.querylog.EsqlCaptureContext;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.common.logging.activity.ActivityLogProducer.EVENT_ACTION_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.EVENT_OUTCOME_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.PARENT_NODE_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.PARENT_TASK_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.TASK_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.X_OPAQUE_ID_FIELD;
import static org.elasticsearch.common.logging.activity.QueryLogging.ES_QUERY_FIELDS_PREFIX;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_INDICES;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_QUERY;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_RESULT_COUNT;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_SHARDS;
import static org.elasticsearch.test.ActivityLoggingUtils.assertMessageFailure;
import static org.elasticsearch.test.ActivityLoggingUtils.assertMessageSuccess;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.asyncEsqlQueryRequest;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;

public class EqlCommandQueryLoggingIT extends AbstractEsqlIntegTestCase {
    private static final String INDEX = "eql_logging";
    static AccumulatingMockAppender appender;
    static Logger queryLog = LogManager.getLogger(QueryLogging.QUERY_LOGGER_NAME);
    static Level origQueryLogLevel = queryLog.getLevel();

    @BeforeClass
    public static void init() throws IllegalAccessException {
        appender = new AccumulatingMockAppender("eql_command_appender");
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
        plugins.add(EqlPlugin.class);
        return plugins;
    }

    @Before
    public void setupIndex() {
        assumeTrue("EQL command is snapshot-only", Build.current().isSnapshot());
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(INDEX)
                .setMapping("@timestamp", "type=date", "event.category", "type=keyword", "pid", "type=long")
        );
        assertNoFailures(
            client().prepareBulk()
                .add(new IndexRequest(INDEX).source("@timestamp", "2026-07-22T10:00:00Z", "event.category", "process", "pid", 100))
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .get()
        );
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

    public void testTheEqlSearchIsLoggedAsAChildOfTheEsqlQuery() {
        String query = "EQL " + INDEX + " \"process where true\" WITH {\"size\": 10} | KEEP pid";
        String opaqueId = randomAlphaOfLength(10);
        String node = internalCluster().getRandomNodeName();
        runQuery(internalCluster().client(node).filterWithHeader(Map.of(Task.X_OPAQUE_ID_HTTP_HEADER, opaqueId)), query);

        Map<String, String> esql = message(EsqlCaptureContext.TYPE);
        assertMessageSuccess(esql, EsqlCaptureContext.TYPE, query);
        assertThat(esql.get(QUERY_FIELD_INDICES), equalTo(INDEX));
        assertThat(esql.get(QUERY_FIELD_RESULT_COUNT), equalTo("1"));
        assertThat(Integer.valueOf(esql.get(QUERY_FIELD_SHARDS + "successful")), greaterThanOrEqualTo(1));
        assertThat(esql.get(X_OPAQUE_ID_FIELD), equalTo(opaqueId));

        Map<String, String> eql = message(EqlCaptureContext.TYPE);
        assertThat(eql.get(EVENT_OUTCOME_FIELD), equalTo("success"));
        assertThat(eql.get(EVENT_ACTION_FIELD), equalTo("eql-query"));
        assertThat(eql.get(QUERY_FIELD_QUERY), equalTo("process where true"));
        assertThat(eql.get(QUERY_FIELD_INDICES), equalTo(INDEX));
        assertThat(eql.get(QUERY_FIELD_RESULT_COUNT), equalTo("1"));
        assertThat(eql.get(X_OPAQUE_ID_FIELD), equalTo(opaqueId));
        assertChildOf(eql, esql, node);
    }

    public void testAnEqlParseErrorIsLoggedAsAFailedEsqlQuery() {
        String query = "EQL " + INDEX + " \"process where\"";
        expectThrows(ParsingException.class, () -> runQuery(client(), query));

        assertThat(messages(), hasSize(1));
        assertMessageFailure(
            message(EsqlCaptureContext.TYPE),
            EsqlCaptureContext.TYPE,
            query,
            ParsingException.class,
            "cannot parse EQL query"
        );
    }

    public void testAnEqlEngineErrorIsLoggedOnBothEntries() {
        String query = "EQL " + INDEX + " \"process where zzz == 1\" WITH {\"size\": 10}";
        String node = internalCluster().getRandomNodeName();
        expectThrows(VerificationException.class, () -> runQuery(internalCluster().client(node), query));

        Map<String, String> esql = message(EsqlCaptureContext.TYPE);
        assertMessageFailure(esql, EsqlCaptureContext.TYPE, query, VerificationException.class, "EQL query failed");
        assertThat(esql.get("error.message"), containsString("Unknown column [zzz]"));

        Map<String, String> eql = message(EqlCaptureContext.TYPE);
        assertMessageFailure(eql, EqlCaptureContext.TYPE, "process where zzz == 1", null, "Unknown column [zzz]");
        assertChildOf(eql, esql, node);
    }

    private static void runQuery(Client client, String query) {
        EsqlQueryRequest request = randomBoolean()
            ? syncEsqlQueryRequest(query)
            : asyncEsqlQueryRequest(query).waitForCompletionTimeout(TimeValue.timeValueMinutes(1));
        client.execute(EsqlQueryAction.INSTANCE, request).actionGet(TEST_REQUEST_TIMEOUT).close();
    }

    private static void assertChildOf(Map<String, String> child, Map<String, String> parent, String parentNode) {
        assertThat(child.get(PARENT_TASK_ID_FIELD), equalTo(parent.get(TASK_ID_FIELD)));
        assertThat(child.get(PARENT_NODE_ID_FIELD), equalTo(getNodeId(parentNode)));
    }

    private static Map<String, String> message(String type) {
        List<Map<String, String>> messages = messages().stream()
            .filter(message -> type.equals(message.get(ES_QUERY_FIELDS_PREFIX + "type")))
            .toList();
        assertThat(messages, hasSize(1));
        return messages.getFirst();
    }

    private static List<Map<String, String>> messages() {
        synchronized (appender.events) {
            return appender.events.stream().map(ActivityLoggingUtils::getMessageData).toList();
        }
    }
}
