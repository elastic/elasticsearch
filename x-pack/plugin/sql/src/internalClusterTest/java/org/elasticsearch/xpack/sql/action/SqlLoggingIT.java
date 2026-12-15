/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.sql.action;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.common.logging.AccumulatingMockAppender;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.logging.activity.QueryCaptureContext;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.indices.SystemIndexDescriptorUtils;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SystemIndexPlugin;
import org.elasticsearch.test.ActivityLoggingUtils;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.core.async.DeleteAsyncResultRequest;
import org.elasticsearch.xpack.core.async.GetAsyncResultRequest;
import org.elasticsearch.xpack.core.async.TransportDeleteAsyncResultAction;
import org.elasticsearch.xpack.ql.index.MappingException;
import org.elasticsearch.xpack.sql.analysis.analyzer.VerificationException;
import org.elasticsearch.xpack.sql.logging.SqlCaptureContext;
import org.elasticsearch.xpack.sql.plugin.SqlAsyncGetResultsAction;
import org.elasticsearch.xpack.sql.proto.Mode;
import org.elasticsearch.xpack.sql.proto.SqlTypedParamValue;
import org.elasticsearch.xpack.sql.proto.SqlVersions;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.common.logging.activity.QueryLogging.ES_QUERY_FIELDS_PREFIX;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_FILTER;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_INDICES;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_IS_SYSTEM;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_PARAMS;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_RESULT_COUNT;
import static org.elasticsearch.test.ActivityLoggingUtils.assertMessageFailure;
import static org.elasticsearch.test.ActivityLoggingUtils.assertMessageSuccess;
import static org.elasticsearch.test.ActivityLoggingUtils.getMessageData;
import static org.elasticsearch.test.ActivityLoggingUtils.getMessageField;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

public class SqlLoggingIT extends AbstractSqlBlockingIntegTestCase {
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

    @Before
    public void enableLog() {
        ActivityLoggingUtils.enableLoggers();
        appender.reset();
    }

    @After
    public void restoreLog() {
        ActivityLoggingUtils.disableLoggers();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), TestSystemIndexPlugin.class);
    }

    public void testSqlLogging() {
        prepareIndex();

        boolean dataBeforeCount = randomBoolean();
        String columns = dataBeforeCount ? "data, count" : "count, data";
        String query = "SELECT " + columns + " FROM test ORDER BY count";
        SqlQueryResponse response = new SqlQueryRequestBuilder(client()).query(query)
            .mode(Mode.JDBC)
            .version(SqlVersions.SERVER_COMPAT_VERSION.toString())
            .get();
        assertThat(response.size(), equalTo(2L));
        assertThat(response.columns(), hasSize(2));
        assertThat(appender.events.size(), equalTo(2));

        var searchMessage = getMessageData(appender.events.get(0));
        var sqlMessage = getMessageData(appender.events.get(1));
        assertMessageSuccess(sqlMessage, SqlCaptureContext.TYPE, query);
        assertThat(sqlMessage.get(QUERY_FIELD_RESULT_COUNT), equalTo("2"));
        assertThat(sqlMessage.get(QUERY_FIELD_INDICES), equalTo("test"));
    }

    /**
     * The indices are logged as the query names them: a multi-index pattern is split into its expressions, wildcards are kept as
     * written, and a query that reads no index logs none.
     */
    public void testSqlLoggingIndices() {
        prepareIndex();

        String patternQuery = "SELECT data FROM \"test,tes*\" ORDER BY count";
        assertThat(new SqlQueryRequestBuilder(client()).query(patternQuery).get().size(), equalTo(2L));
        Map<String, String> message = sqlMessage();
        assertMessageSuccess(message, SqlCaptureContext.TYPE, patternQuery);
        assertThat(message.get(QUERY_FIELD_INDICES), equalTo("test,tes*"));

        for (String noIndexQuery : List.of("SELECT 1", "SHOW TABLES")) {
            appender.reset();
            new SqlQueryRequestBuilder(client()).query(noIndexQuery).get();
            message = sqlMessage();
            assertMessageSuccess(message, SqlCaptureContext.TYPE, noIndexQuery);
            assertThat(message.get(QUERY_FIELD_INDICES), equalTo(""));
        }
    }

    /**
     * A query that only reads system indices is not logged, unless logging of system searches is enabled.
     */
    public void testSqlLoggingSystemIndex() {
        assertAcked(indicesAdmin().prepareCreate(TestSystemIndexPlugin.INDEX_NAME).setMapping("host", "type=keyword").get());
        client().prepareBulk()
            .add(new IndexRequest(TestSystemIndexPlugin.INDEX_NAME).id("1").source("host", "192.168.0.1"))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        ensureYellow(TestSystemIndexPlugin.INDEX_NAME);

        String query = "SELECT host FROM \"" + TestSystemIndexPlugin.INDEX_NAME + "\"";
        assertThat(new SqlQueryRequestBuilder(client()).query(query).get().size(), equalTo(1L));
        assertThat(appender.events, empty());

        ActivityLoggingUtils.enableLoggingSystem();
        try {
            assertThat(new SqlQueryRequestBuilder(client()).query(query).get().size(), equalTo(1L));
            Map<String, String> message = sqlMessage();
            assertMessageSuccess(message, SqlCaptureContext.TYPE, query);
            assertThat(message.get(QUERY_FIELD_INDICES), equalTo(TestSystemIndexPlugin.INDEX_NAME));
            assertThat(message.get(QUERY_FIELD_IS_SYSTEM), equalTo("true"));
        } finally {
            ActivityLoggingUtils.disableLoggingSystem();
        }
    }

    public void testSqlLoggingFilter() {
        prepareIndex();
        QueryBuilder filter = new TermQueryBuilder("host", "192.168.0.1");
        String query = "SELECT host FROM test LIMIT 100";
        SqlQueryResponse response = new SqlQueryRequestBuilder(client()).query(query)
            .filter(filter)
            .mode(Mode.JDBC)
            .version(SqlVersions.SERVER_COMPAT_VERSION.toString())
            .get();
        assertThat(response.size(), equalTo(2L));
        assertThat(appender.events.size(), equalTo(2));

        var sqlMessage = getMessageData(appender.events.get(1));
        assertMessageSuccess(sqlMessage, SqlCaptureContext.TYPE, query);
        assertThat(sqlMessage.get(QUERY_FIELD_RESULT_COUNT), equalTo("2"));
        assertThat(
            sqlMessage.get(QUERY_FIELD_FILTER),
            equalTo(QueryCaptureContext.filterToLogString(filter, ToXContent.EMPTY_PARAMS).get())
        );
    }

    @SuppressWarnings("unchecked")
    public void testSqlLoggingParams() {
        prepareIndex();
        String query = "SELECT data, count FROM test WHERE host = ? AND count < ? ORDER BY count";
        SqlQueryRequest request = new SqlQueryRequestBuilder(client()).query(query)
            .mode(Mode.JDBC)
            .version(SqlVersions.SERVER_COMPAT_VERSION.toString())
            .request();
        request.params(List.of(new SqlTypedParamValue("keyword", "192.168.0.1"), new SqlTypedParamValue("integer", 100)));
        SqlQueryResponse response = client().execute(SqlQueryAction.INSTANCE, request).actionGet();
        assertThat(response.size(), equalTo(2L));
        assertThat(appender.events.size(), equalTo(2));

        var sqlMessage = getMessageData(appender.events.get(1));
        assertMessageSuccess(sqlMessage, SqlCaptureContext.TYPE, query);
        assertThat(sqlMessage.get(QUERY_FIELD_RESULT_COUNT), equalTo("2"));
        var params = (Map<String, Object>) getMessageField(appender.events.get(1), QUERY_FIELD_PARAMS);
        assertNotNull(params);
        assertThat(params, hasKey(QueryLogging.QUERY_FIELD_PARAM_POSITIONAL));
        var posParams = (List<Object>) params.get(QueryLogging.QUERY_FIELD_PARAM_POSITIONAL);
        assertThat(posParams, hasSize(2));
        assertThat(posParams.get(0), equalTo("192.168.0.1"));
        assertThat(posParams.get(1), equalTo("100"));
    }

    public void testSqlFailureLogging() {
        String query = "SELECT data, count FROM test ORDER BY count";
        expectThrows(VerificationException.class, () -> new SqlQueryRequestBuilder(client()).query(query).get());
        assertThat(appender.events.size(), equalTo(1));
        var message = getMessageData(appender.getLastEventAndReset());
        assertMessageFailure(message, SqlCaptureContext.TYPE, query, VerificationException.class, "Unknown index [test]");
        assertThat(message.get(QUERY_FIELD_RESULT_COUNT), equalTo("0"));
        // The index the query asked for is logged even though it could not be resolved
        assertThat(message.get(QUERY_FIELD_INDICES), equalTo("test"));
    }

    /**
     * A query over several tables is rejected, and logs all the tables it asked for.
     */
    public void testSqlMultipleTablesFailureLogging() {
        String query = "SELECT * FROM test, test2";
        expectThrows(MappingException.class, () -> new SqlQueryRequestBuilder(client()).query(query).get());
        assertThat(appender.events.size(), equalTo(1));
        var message = getMessageData(appender.getLastEventAndReset());
        assertMessageFailure(
            message,
            SqlCaptureContext.TYPE,
            query,
            MappingException.class,
            "Queries with multiple indices are not supported"
        );
        assertThat(message.get(QUERY_FIELD_INDICES), equalTo("test,test2"));
    }

    /**
     * When an async SQL request runs longer than the wait_for_completion_timeout, the activity log
     * is written with the correct (non-zero) result count when the query completes in the background.
     */
    public void testAsyncLogging() throws Exception {
        prepareIndex();

        String query = "SELECT data, count FROM test ORDER BY count";
        SqlQueryRequestBuilder builder = new SqlQueryRequestBuilder(client()).query(query)
            .waitForCompletionTimeout(TimeValue.timeValueMillis(1));

        List<SearchBlockPlugin> plugins = initBlockFactory(true, false);

        SqlQueryResponse initialResponse = client().execute(SqlQueryAction.INSTANCE, builder.request()).get();
        assertThat(initialResponse.isRunning(), is(true));
        assertThat(initialResponse.isPartial(), is(true));

        awaitForBlockedSearches(plugins, "test");

        GetAsyncResultRequest getResultsRequest = new GetAsyncResultRequest(initialResponse.id()).setKeepAlive(
            TimeValue.timeValueMinutes(10)
        ).setWaitForCompletionTimeout(TimeValue.THIRTY_SECONDS);
        ActionFuture<SqlQueryResponse> future = client().execute(SqlAsyncGetResultsAction.INSTANCE, getResultsRequest);
        disableBlocks(plugins);

        SqlQueryResponse response = future.get();
        assertThat(response.isRunning(), is(false));
        assertThat(response.isPartial(), is(false));
        assertThat(response.rows().size(), equalTo(2));

        Map<String, String> message = appender.events.stream()
            .map(ActivityLoggingUtils::getMessageData)
            .filter(m -> SqlCaptureContext.TYPE.equals(m.get(ES_QUERY_FIELDS_PREFIX + "type")))
            .findFirst()
            .orElseThrow(() -> new AssertionError("expected SQL log event not found"));
        assertMessageSuccess(message, SqlCaptureContext.TYPE, query);
        assertThat(message.get(QUERY_FIELD_RESULT_COUNT), equalTo("2"));

        AcknowledgedResponse deleteResponse = client().execute(
            TransportDeleteAsyncResultAction.TYPE,
            new DeleteAsyncResultRequest(response.id())
        ).actionGet();
        assertThat(deleteResponse.isAcknowledged(), equalTo(true));
    }

    /** The log message of the SQL query; the searches it runs are logged as well, as events of their own. */
    private static Map<String, String> sqlMessage() {
        return appender.events.stream()
            .map(ActivityLoggingUtils::getMessageData)
            .filter(m -> SqlCaptureContext.TYPE.equals(m.get(ES_QUERY_FIELDS_PREFIX + "type")))
            .findFirst()
            .orElseThrow(() -> new AssertionError("expected SQL log event not found"));
    }

    private void prepareIndex() {
        assertAcked(indicesAdmin().prepareCreate("test").setMapping("host", "type=keyword").get());
        client().prepareBulk()
            .add(new IndexRequest("test").id("1").source("data", "bar", "count", 42, "host", "192.168.0.1"))
            .add(new IndexRequest("test").id("2").source("data", "baz", "count", 43, "host", "192.168.0.1"))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        ensureYellow("test");
    }

    /** Registers a system index, for queries that should be filtered out of the log as system searches. */
    public static class TestSystemIndexPlugin extends Plugin implements SystemIndexPlugin {

        static final String INDEX_NAME = ".sql-logging-system-index";

        @Override
        public Collection<SystemIndexDescriptor> getSystemIndexDescriptors(Settings settings) {
            return List.of(SystemIndexDescriptorUtils.createUnmanaged(INDEX_NAME + "*", "System index for " + getTestClass().getName()));
        }

        @Override
        public String getFeatureName() {
            return SqlLoggingIT.class.getSimpleName();
        }

        @Override
        public String getFeatureDescription() {
            return "test plugin for logging of SQL queries on system indices";
        }
    }
}
