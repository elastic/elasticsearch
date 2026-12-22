/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.NoSeedNodeLeftException;
import org.junit.Before;

import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.notNullValue;

public class CrossClusterIntoIT extends AbstractCrossClusterTestCase {

    @Override
    protected boolean reuseClusters() {
        return false;
    }

    @Override
    protected Settings nodeSettings() {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings());
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            // The setting is rejected while the feature flag is off, which would fail the clusters before the tests can be skipped.
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        return settings.build();
    }

    @Before
    public void requiresIntoCommand() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
    }

    /** The rows of the remote cluster are written to the destination of the local cluster, and nothing is written remotely. */
    public void testRemoteSourceIsWrittenLocally() throws Exception {
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        setupClusters(2);

        assertInto("FROM " + REMOTE_CLUSTER_1 + ":logs-* | KEEP tag, v", "dest-remote", 10, List.of(List.of("remote", 10L)));
        assertInto(
            "FROM logs-*," + REMOTE_CLUSTER_1 + ":logs-* | KEEP tag, v",
            "dest-both",
            20,
            List.of(List.of("local", 10L), List.of("remote", 10L))
        );
        // The rows are filtered and evaluated in the fragment that the remote cluster runs.
        assertInto(
            "FROM logs-*," + REMOTE_CLUSTER_1 + ":logs-* | WHERE v >= 4 | EVAL w = v + 1 | KEEP tag, w",
            "dest-filtered",
            14,
            List.of(List.of("local", 6L), List.of("remote", 8L))
        );
        assertThat(
            client(REMOTE_CLUSTER_1).admin().indices().prepareGetIndex(TEST_REQUEST_TIMEOUT).get().getIndices(),
            arrayContaining(REMOTE_INDEX)
        );
    }

    /** A remote pattern that matches no index leaves a query that reads the local cluster only, which writes its rows. */
    public void testRemotePatternThatMatchesNothing() throws Exception {
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        setupClusters(2);

        assertInto("FROM logs-*," + REMOTE_CLUSTER_1 + ":nomatch* | KEEP tag, v", "dest-nomatch", 10, List.of(List.of("local", 10L)));
        assertThat(
            client(REMOTE_CLUSTER_1).admin().indices().prepareGetIndex(TEST_REQUEST_TIMEOUT).get().getIndices(),
            arrayContaining(REMOTE_INDEX)
        );
    }

    /** The rows are on the coordinator already when the query aggregates or limits them. */
    public void testRemoteSourceBelowAPipelineBreaker() throws Exception {
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        setupClusters(2);

        assertInto(
            "FROM logs-*," + REMOTE_CLUSTER_1 + ":logs-* | STATS v = SUM(v) BY tag",
            "dest-stats",
            2,
            List.of(List.of("local", 1L), List.of("remote", 1L))
        );
        try (EsqlQueryResponse response = runQuery("FROM dest-stats | KEEP tag, v | SORT tag", null)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of("local", 45L), List.of("remote", 285L))));
        }
        assertInto(
            "FROM logs-*," + REMOTE_CLUSTER_1 + ":logs-* | SORT tag, v | LIMIT 13 | KEEP tag, v",
            "dest-limit",
            13,
            List.of(List.of("local", 10L), List.of("remote", 3L))
        );
    }

    /** Runs {@code query | INTO destination} and checks the rows it reports and the rows of each tag in the destination. */
    private void assertInto(String query, String destination, long rows, List<List<Object>> rowsByTag) {
        assertAcked(client(LOCAL_CLUSTER).admin().indices().prepareCreate(destination));
        try (EsqlQueryResponse response = runQuery(query + " | INTO " + destination, null)) {
            List<List<Object>> stats = getValuesList(response);
            assertThat(stats, hasSize(1));
            assertThat(stats.getFirst().subList(0, 5), equalTo(List.of(rows, rows, 0L, 0L, 0L)));
        }
        client(LOCAL_CLUSTER).admin().indices().prepareRefresh(destination).get();
        try (EsqlQueryResponse response = runQuery("FROM " + destination + " | STATS c = COUNT(*) BY tag | KEEP tag, c | SORT tag", null)) {
            assertThat(getValuesList(response), equalTo(rowsByTag));
        }
    }

    public void testRemoteThatTheQueryExcludesIsNotARemoteSource() throws Exception {
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        setupClusters(2);
        assertAcked(client(LOCAL_CLUSTER).admin().indices().prepareCreate("dest-into"));

        String query = "FROM logs-*," + REMOTE_CLUSTER_1 + ":logs-*,-" + REMOTE_CLUSTER_1 + ":* | KEEP v | INTO dest-into";
        try (EsqlQueryResponse response = runQuery(query, null)) {
            List<List<Object>> values = getValuesList(response);
            assertThat(values, hasSize(1));
            assertThat((Long) values.getFirst().getFirst(), greaterThan(0L));
        }
    }

    /**
     * A remote that is unavailable fails the query even when it can be skipped: the rows of the other clusters would be written, and
     * the destination would silently lack the rows of this one.
     */
    public void testUnavailableRemoteIsNotSkipped() throws Exception {
        setupClusters(2);
        setSkipUnavailable(REMOTE_CLUSTER_1, true);
        assertAcked(client(LOCAL_CLUSTER).admin().indices().prepareCreate("dest-into"));
        cluster(REMOTE_CLUSTER_1).close();

        for (String source : List.of(REMOTE_CLUSTER_1 + ":logs-*", "logs-*," + REMOTE_CLUSTER_1 + ":logs-*")) {
            Exception e = expectThrows(Exception.class, () -> runQuery("FROM " + source + " | KEEP v | INTO dest-into", null).close());
            assertThat(ExceptionsHelper.unwrap(e, ConnectTransportException.class, NoSeedNodeLeftException.class), notNullValue());
            client(LOCAL_CLUSTER).admin().indices().prepareRefresh("dest-into").get();
            try (EsqlQueryResponse response = runQuery("FROM dest-into | STATS c = COUNT(*)", null)) {
                assertThat(getValuesList(response), equalTo(List.of(List.of(0L))));
            }
        }
    }
}
