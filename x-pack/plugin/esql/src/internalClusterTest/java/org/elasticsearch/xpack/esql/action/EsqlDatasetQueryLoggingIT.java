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
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.common.logging.AccumulatingMockAppender;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ActivityLoggingUtils;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.DatasetClosedException;
import org.elasticsearch.xpack.esql.datasources.dataset.CloseDatasetAction;
import org.elasticsearch.xpack.esql.querylog.EsqlLogProducer;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.ActivityLoggingUtils.getMessageField;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.emptyArray;
import static org.hamcrest.Matchers.notNullValue;

/**
 * The query log of queries over datasets: which datasets and data sources they resolved, and their split discovery.
 */
public class EsqlDatasetQueryLoggingIT extends AbstractExternalDataSourceIT {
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
    public void disableLog() {
        ActivityLoggingUtils.disableLoggers();
    }

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    public void testDatasetQuery() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), "emp_no:integer\n1\n2\n");
        String uri = dir.resolve("data.csv").toUri().toString();
        registerDataset("logged_ds_b", uri, Map.of("format", "csv"));
        registerDataset("logged_ds_a", uri, Map.of("format", "csv"));

        LogEvent event = loggedEvent("logged_ds_b, logged_ds_a");
        assertThat((String[]) getMessageField(event, QueryLogging.QUERY_FIELD_INDICES), emptyArray());
        // sorted, and the data source both datasets share is logged once
        assertThat((String[]) getMessageField(event, EsqlLogProducer.DATASETS_FIELD), arrayContaining("logged_ds_a", "logged_ds_b"));
        assertThat((String[]) getMessageField(event, EsqlLogProducer.DATA_SOURCES_FIELD), arrayContaining("test_ds"));
        assertThat(getMessageField(event, EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY), notNullValue());
        assertThat(getMessageField(event, EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY_CPU), notNullValue());
    }

    /** A dataset resolved through a view, itself resolved through another view: the dataset and both views are logged. */
    public void testDatasetQueryThroughNestedViews() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), "emp_no:integer\n1\n2\n");
        registerDataset("viewed_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));
        createView("inner_view", "FROM viewed_ds");
        createView("outer_view", "FROM inner_view");
        try {
            LogEvent event = loggedEvent("outer_view");
            assertThat((String[]) getMessageField(event, EsqlLogProducer.DATASETS_FIELD), arrayContaining("viewed_ds"));
            assertThat((String[]) getMessageField(event, EsqlLogProducer.DATA_SOURCES_FIELD), arrayContaining("test_ds"));
            assertThat((String[]) getMessageField(event, EsqlLogProducer.VIEWS_FIELD), arrayContaining("inner_view", "outer_view"));
        } finally {
            assertAcked(
                client().execute(
                    DeleteViewAction.INSTANCE,
                    new DeleteViewAction.Request(TIMEOUT, TIMEOUT, new String[] { "outer_view", "inner_view" })
                ).actionGet(TIMEOUT)
            );
        }
    }

    /** A query over an index and a dataset that fails in planning still logs the index and the dataset it named. */
    public void testFailedDatasetQuery() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), "emp_no:integer\n1\n2\n");
        registerDataset("failed_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));
        client().prepareIndex("failed_index").setSource("emp_no", 1).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        expectThrows(
            VerificationException.class,
            () -> run(syncEsqlQueryRequest("FROM failed_index, failed_ds | STATS c = COUNT(no_such_field)"), TIMEOUT)
        );
        LogEvent event = appender.getLastEventAndReset();
        assertThat((String[]) getMessageField(event, QueryLogging.QUERY_FIELD_INDICES), arrayContaining("failed_index"));
        assertThat((String[]) getMessageField(event, EsqlLogProducer.DATASETS_FIELD), arrayContaining("failed_ds"));
        assertThat((String[]) getMessageField(event, EsqlLogProducer.DATA_SOURCES_FIELD), arrayContaining("test_ds"));
    }

    /** A query refused because its dataset is closed still logs the dataset. */
    public void testClosedDatasetQuery() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), "emp_no:integer\n1\n");
        registerDataset("closed_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));
        assertAcked(
            client().execute(CloseDatasetAction.INSTANCE, new CloseDatasetAction.Request(TIMEOUT, TIMEOUT, new String[] { "closed_ds" }))
        );

        expectThrows(DatasetClosedException.class, () -> run(syncEsqlQueryRequest("FROM closed_ds | LIMIT 1"), TIMEOUT));
        LogEvent event = appender.getLastEventAndReset();
        assertThat((String[]) getMessageField(event, EsqlLogProducer.DATASETS_FIELD), arrayContaining("closed_ds"));
        assertThat((String[]) getMessageField(event, EsqlLogProducer.DATA_SOURCES_FIELD), arrayContaining("test_ds"));
    }

    public void testIndexQuery() {
        client().prepareIndex("logged_index").setSource("emp_no", 1).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        LogEvent event = loggedEvent("logged_index");
        assertThat((String[]) getMessageField(event, EsqlLogProducer.DATASETS_FIELD), emptyArray());
        assertThat((String[]) getMessageField(event, EsqlLogProducer.DATA_SOURCES_FIELD), emptyArray());
    }

    private void createView(String name, String query) {
        assertAcked(
            client().execute(PutViewAction.INSTANCE, new PutViewAction.Request(TIMEOUT, TIMEOUT, new View(name, query))).actionGet(TIMEOUT)
        );
    }

    private LogEvent loggedEvent(String source) {
        try (var ignored = run(syncEsqlQueryRequest("FROM " + source + " | LIMIT 10"), TIMEOUT)) {
            return appender.getLastEventAndReset();
        }
    }
}
