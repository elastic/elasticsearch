/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo.Cluster.Status;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.CrossClusterSubqueryIT.assertClusterEsqlExecutionInfo;
import static org.elasticsearch.xpack.esql.action.CrossClusterSubqueryIT.assertClusterEsqlExecutionInfoFailureReason;
import static org.hamcrest.Matchers.equalTo;

/**
 * CCS tests for {@code LEFT OUTER JOIN} and {@code INNER JOIN} on a subquery when a remote cluster is unavailable (fully
 * disconnected), on the left side or in the subquery. Covers both {@code skip_unavailable=true} and {@code skip_unavailable=false}.
 * The data is described in {@link AbstractCrossClusterSubqueryJoinTestCase}.
 */
public class CrossClusterSubqueryJoinUnavailableRemotesIT extends AbstractCrossClusterSubqueryJoinTestCase {

    /**
     * Each test closes {@link #REMOTE_CLUSTER_1} and does not restart it. Returning {@code false} here causes the framework to tear
     * down and recreate all clusters between test methods, so a closed cluster in one test cannot affect the next.
     */
    @Override
    protected boolean reuseClusters() {
        return false;
    }

    /**
     * With {@code skip_unavailable=true}, a disconnected remote cluster is skipped, whether the left side or the subquery reads it,
     * and the query runs over the rows of the other clusters.
     */
    public void testDisconnectedClusterSkipUnavailableTrue() throws IOException {
        setSkipUnavailable(REMOTE_CLUSTER_1, true);
        setSkipUnavailable(REMOTE_CLUSTER_2, true);
        try {
            cluster(REMOTE_CLUSTER_1).close();
            try (EsqlQueryResponse resp = runQuery("""
                FROM *:events
                | LEFT OUTER JOIN (FROM colors | WHERE color == "red") ON color
                | STATS c = COUNT(*), labels = COUNT(label) BY tag
                """, randomBoolean())) {
                assertTrue(resp.isPartial());
                assertThat(getValuesList(resp), equalTo(List.of(List.of(6L, 3L, REMOTE_CLUSTER_2))));
                assertRemoteCluster1Skipped(resp.getExecutionInfo());
            }
            try (EsqlQueryResponse resp = runQuery("""
                FROM *:events
                | INNER JOIN (FROM colors | WHERE color == "red") ON color
                | STATS c = COUNT(*), labels = COUNT(label) BY tag
                """, randomBoolean())) {
                assertTrue(resp.isPartial());
                assertThat(getValuesList(resp), equalTo(List.of(List.of(3L, 3L, REMOTE_CLUSTER_2))));
                assertRemoteCluster1Skipped(resp.getExecutionInfo());
            }
            try (EsqlQueryResponse resp = runQuery("""
                FROM events
                | LEFT OUTER JOIN (FROM *:colors | WHERE color == "red") ON color
                | STATS c = COUNT(*) BY label
                | SORT label
                """, randomBoolean())) {
                assertTrue(resp.isPartial());
                assertThat(getValuesList(resp), equalTo(List.of(List.of(3L, "remote-b-red"), Arrays.asList(3L, null))));
                assertRemoteCluster1Skipped(resp.getExecutionInfo());
            }
        } finally {
            clearSkipUnavailable(3);
        }
    }

    /**
     * With {@code skip_unavailable=false}, a disconnected remote cluster fails the query, whether the left side or the subquery
     * reads it.
     */
    public void testDisconnectedClusterSkipUnavailableFalse() throws IOException {
        setSkipUnavailable(REMOTE_CLUSTER_1, false);
        setSkipUnavailable(REMOTE_CLUSTER_2, false);
        try {
            cluster(REMOTE_CLUSTER_1).close();
            for (String query : List.of("""
                FROM *:events
                | LEFT OUTER JOIN (FROM colors) ON color
                | STATS c = COUNT(*) BY label
                """, """
                FROM events
                | INNER JOIN (FROM *:colors) ON color
                | STATS c = COUNT(*) BY label
                """)) {
                Exception e = expectThrows(ElasticsearchException.class, () -> runQuery(query, randomBoolean()).close());
                assertTrue(query, ExceptionsHelper.isRemoteUnavailableException(e));
            }
        } finally {
            clearSkipUnavailable(3);
        }
    }

    private static void assertRemoteCluster1Skipped(EsqlExecutionInfo executionInfo) {
        assertClusterEsqlExecutionInfo(executionInfo, LOCAL_CLUSTER, Status.SUCCESSFUL);
        assertClusterEsqlExecutionInfo(executionInfo, REMOTE_CLUSTER_1, Status.SKIPPED);
        assertClusterEsqlExecutionInfo(executionInfo, REMOTE_CLUSTER_2, Status.SUCCESSFUL);
        assertClusterEsqlExecutionInfoFailureReason(
            executionInfo,
            REMOTE_CLUSTER_1,
            "Remote cluster [cluster-a] (with setting skip_unavailable=true) is not available"
        );
    }
}
