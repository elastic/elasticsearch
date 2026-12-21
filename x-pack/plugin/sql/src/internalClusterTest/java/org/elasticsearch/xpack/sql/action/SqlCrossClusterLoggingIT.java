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
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.logging.AccumulatingMockAppender;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.AbstractMultiClustersTestCase;
import org.elasticsearch.test.ActivityLoggingUtils;
import org.elasticsearch.xpack.sql.logging.SqlCaptureContext;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.common.logging.activity.QueryLogger.QUERY_LOGGER_ENABLED;
import static org.elasticsearch.common.logging.activity.QueryLogging.ES_QUERY_FIELDS_PREFIX;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_INDICES;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_REMOTES;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_REMOTE_COUNT;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_RESULT_COUNT;
import static org.elasticsearch.test.ActivityLoggingUtils.assertMessageSuccess;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;

/**
 * Verifies what the query log reports about the remote clusters of a cross-cluster SQL query.
 */
public class SqlCrossClusterLoggingIT extends AbstractMultiClustersTestCase {

    private static final String REMOTE_CLUSTER = "cluster_a";
    private static final String INDEX_NAME = "test";

    static AccumulatingMockAppender appender;
    static Logger queryLog = LogManager.getLogger(QueryLogging.QUERY_LOGGER_NAME);
    static Level origQueryLogLevel = queryLog.getLevel();

    @Override
    protected List<String> remoteClusterAlias() {
        return List.of(REMOTE_CLUSTER);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins(String cluster) {
        return List.of(LocalStateSQLXPackPlugin.class);
    }

    @BeforeClass
    public static void initAppender() throws IllegalAccessException {
        appender = new AccumulatingMockAppender("sql_ccs_logging_appender");
        appender.start();
        Loggers.addAppender(queryLog, appender);
        Loggers.setLevel(queryLog, Level.TRACE);
    }

    @AfterClass
    public static void cleanupAppender() {
        Loggers.removeAppender(queryLog, appender);
        appender.stop();
        Loggers.setLevel(queryLog, origQueryLogLevel);
    }

    @Before
    public void enableLog() {
        setQueryLogEnabled("true");
        appender.reset();
    }

    @After
    public void restoreLog() {
        setQueryLogEnabled(null);
    }

    /** The query log is only enabled on the local cluster, which is the one that runs the SQL query; {@code null} resets it. */
    private void setQueryLogEnabled(String enabled) {
        assertAcked(
            client(LOCAL_CLUSTER).admin()
                .cluster()
                .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .setPersistentSettings(Settings.builder().put(QUERY_LOGGER_ENABLED.getKey(), enabled))
                .get()
        );
    }

    /**
     * A table qualified with a remote cluster logs that cluster.
     */
    public void testRemoteTableLogging() {
        prepareIndex(REMOTE_CLUSTER);

        String query = "SELECT data FROM " + REMOTE_CLUSTER + ":" + INDEX_NAME + " ORDER BY count";
        assertThat(new SqlQueryRequestBuilder(client(LOCAL_CLUSTER)).query(query).get().size(), equalTo(2L));

        Map<String, String> message = sqlMessage();
        assertMessageSuccess(message, SqlCaptureContext.TYPE, query);
        assertThat(message.get(QUERY_FIELD_RESULT_COUNT), equalTo("2"));
        assertThat(message.get(QUERY_FIELD_INDICES), equalTo(REMOTE_CLUSTER + ":" + INDEX_NAME));
        assertThat(message.get(QUERY_FIELD_REMOTE_COUNT), equalTo("1"));
        assertThat(message.get(QUERY_FIELD_REMOTES), equalTo("[" + REMOTE_CLUSTER + "]"));
    }

    /**
     * A table that is not qualified reads from the request's catalog, and logs it when it is a remote cluster.
     */
    public void testRemoteCatalogLogging() {
        prepareIndex(REMOTE_CLUSTER);

        String query = "SELECT data FROM " + INDEX_NAME + " ORDER BY count";
        assertThat(new SqlQueryRequestBuilder(client(LOCAL_CLUSTER)).query(query).catalog(REMOTE_CLUSTER).get().size(), equalTo(2L));

        Map<String, String> message = sqlMessage();
        assertMessageSuccess(message, SqlCaptureContext.TYPE, query);
        assertThat(message.get(QUERY_FIELD_INDICES), equalTo(REMOTE_CLUSTER + ":" + INDEX_NAME));
        assertThat(message.get(QUERY_FIELD_REMOTE_COUNT), equalTo("1"));
        assertThat(message.get(QUERY_FIELD_REMOTES), equalTo("[" + REMOTE_CLUSTER + "]"));
    }

    /**
     * A query that only reads local indices logs no remote clusters.
     */
    public void testLocalTableLogging() {
        prepareIndex(LOCAL_CLUSTER);

        String query = "SELECT data FROM " + INDEX_NAME + " ORDER BY count";
        assertThat(new SqlQueryRequestBuilder(client(LOCAL_CLUSTER)).query(query).get().size(), equalTo(2L));

        Map<String, String> message = sqlMessage();
        assertMessageSuccess(message, SqlCaptureContext.TYPE, query);
        assertThat(message.get(QUERY_FIELD_INDICES), equalTo(INDEX_NAME));
        assertNull(message.get(QUERY_FIELD_REMOTE_COUNT));
        assertNull(message.get(QUERY_FIELD_REMOTES));
    }

    /** The log message of the SQL query; the searches it runs are logged as well, as events of their own. */
    private static Map<String, String> sqlMessage() {
        return appender.events.stream()
            .map(ActivityLoggingUtils::getMessageData)
            .filter(m -> SqlCaptureContext.TYPE.equals(m.get(ES_QUERY_FIELDS_PREFIX + "type")))
            .findFirst()
            .orElseThrow(() -> new AssertionError("expected SQL log event not found"));
    }

    private void prepareIndex(String cluster) {
        Client client = client(cluster);
        assertAcked(client.admin().indices().prepareCreate(INDEX_NAME).setMapping("data", "type=keyword", "count", "type=integer").get());
        client.prepareBulk()
            .add(new IndexRequest(INDEX_NAME).id("1").source("data", "bar", "count", 42))
            .add(new IndexRequest(INDEX_NAME).id("2").source("data", "baz", "count", 43))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }
}
