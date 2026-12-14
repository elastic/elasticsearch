/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.core.Strings;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;

/**
 * Integration tests for {@code LEFT OUTER JOIN} and {@code INNER JOIN} on a subquery across clusters (CCS). Covers a left side,
 * a subquery, or both, that read remote clusters; that the join runs on the coordinator when its left side reads a remote cluster,
 * so the subquery's result never leaves the coordinating cluster; a {@code LOOKUP JOIN} around such a join; and the short forms
 * {@code LEFT JOIN} and {@code JOIN} on a bare, possibly remote, name. The data is described in
 * {@link AbstractCrossClusterSubqueryJoinTestCase}.
 */
public class CrossClusterSubqueryJoinIT extends AbstractCrossClusterSubqueryJoinTestCase {

    /**
     * The left side reads both remote clusters and the subquery the local cluster. A {@code LEFT OUTER JOIN} keeps every left row,
     * with the subquery's label where its color matches, and an {@code INNER JOIN} only the rows with a match.
     */
    public void testJoinRemoteLeftLocalSubquery() {
        for (String join : List.of("LEFT OUTER", "INNER")) {
            try (EsqlQueryResponse resp = runQuery(Strings.format("""
                FROM *:events
                | %s JOIN (FROM colors | WHERE color == "red") ON color
                | KEEP tag, id, label
                | SORT tag, id
                """, join), randomBoolean())) {
                List<List<Object>> expected = new ArrayList<>();
                for (String cluster : List.of(REMOTE_CLUSTER_1, REMOTE_CLUSTER_2)) {
                    for (int id = 1; id <= 6; id++) {
                        if (id % 2 == 1) {
                            expected.add(List.of(cluster, id, "local-red"));
                        } else if (join.equals("LEFT OUTER")) {
                            expected.add(Arrays.asList(cluster, id, null));
                        }
                    }
                }
                assertThat(join, getValuesList(resp), equalTo(expected));
                // the subquery reads the local cluster (1 shard), the main query both remotes (1 shard each)
                assertCCSExecutionInfoDetailsWithShards(
                    resp.getExecutionInfo(),
                    Map.of(LOCAL_CLUSTER, 1, REMOTE_CLUSTER_1, 1, REMOTE_CLUSTER_2, 1)
                );
            }
        }
    }

    /**
     * The left side reads the local cluster and the subquery a remote one.
     */
    public void testJoinLocalLeftRemoteSubquery() {
        for (String join : List.of("LEFT OUTER", "INNER")) {
            try (EsqlQueryResponse resp = runQuery(Strings.format("""
                FROM events
                | %s JOIN (FROM cluster-a:colors | WHERE color == "blue") ON color
                | KEEP id, label
                | SORT id
                """, join), randomBoolean())) {
                List<List<Object>> expected = new ArrayList<>();
                for (int id = 1; id <= 6; id++) {
                    if (id % 2 == 0) {
                        expected.add(List.of(id, "cluster-a-blue"));
                    } else if (join.equals("LEFT OUTER")) {
                        expected.add(Arrays.asList(id, null));
                    }
                }
                assertThat(join, getValuesList(resp), equalTo(expected));
                assertCCSExecutionInfoDetailsWithShards(resp.getExecutionInfo(), Map.of(LOCAL_CLUSTER, 1, REMOTE_CLUSTER_1, 1));
            }
        }
    }

    /**
     * The left side reads one remote cluster and the subquery the other.
     */
    public void testJoinBothRemote() {
        try (EsqlQueryResponse resp = runQuery("""
            FROM cluster-a:events
            | INNER JOIN (FROM remote-b:colors) ON color
            | STATS c = COUNT(*) BY label
            | SORT label
            """, randomBoolean())) {
            assertThat(getValuesList(resp), equalTo(List.of(List.of(3L, "remote-b-blue"), List.of(3L, "remote-b-red"))));
            assertCCSExecutionInfoDetailsWithShards(resp.getExecutionInfo(), Map.of(REMOTE_CLUSTER_1, 1, REMOTE_CLUSTER_2, 1));
        }
    }

    /**
     * {@code LEFT JOIN cluster-a:colors} is short for {@code LEFT OUTER JOIN (FROM cluster-a:colors)}, so the bare remote name
     * reads that remote cluster.
     */
    public void testLeftJoinRemoteTarget() {
        try (EsqlQueryResponse resp = runQuery("""
            FROM events
            | LEFT JOIN cluster-a:colors ON color
            | KEEP id, label
            | SORT id
            """, randomBoolean())) {
            assertThat(
                getValuesList(resp),
                equalTo(
                    List.of(
                        List.of(1, "cluster-a-red"),
                        List.of(2, "cluster-a-blue"),
                        List.of(3, "cluster-a-red"),
                        List.of(4, "cluster-a-blue"),
                        List.of(5, "cluster-a-red"),
                        List.of(6, "cluster-a-blue")
                    )
                )
            );
            assertCCSExecutionInfoDetailsWithShards(resp.getExecutionInfo(), Map.of(LOCAL_CLUSTER, 1, REMOTE_CLUSTER_1, 1));
        }
    }

    /**
     * {@code JOIN colors} is short for {@code INNER JOIN (FROM colors)}. The left side reads both remote clusters and the bare name
     * the local cluster.
     */
    public void testJoinRemoteLeftLocalTarget() {
        try (EsqlQueryResponse resp = runQuery("""
            FROM *:events
            | JOIN colors ON color
            | STATS c = COUNT(*) BY tag, label
            | SORT tag, label
            """, randomBoolean())) {
            assertThat(
                getValuesList(resp),
                equalTo(
                    List.of(
                        List.of(3L, "cluster-a", "local-blue"),
                        List.of(3L, "cluster-a", "local-red"),
                        List.of(3L, "remote-b", "local-blue"),
                        List.of(3L, "remote-b", "local-red")
                    )
                )
            );
            assertCCSExecutionInfoDetailsWithShards(
                resp.getExecutionInfo(),
                Map.of(LOCAL_CLUSTER, 1, REMOTE_CLUSTER_1, 1, REMOTE_CLUSTER_2, 1)
            );
        }
    }

    /**
     * A bare {@code *:colors} reads every remote cluster, as {@code FROM *:colors} does, so each local event matches the label of
     * its color on both remote clusters.
     */
    public void testJoinWildcardRemoteTarget() {
        try (EsqlQueryResponse resp = runQuery("""
            FROM events
            | JOIN *:colors ON color
            | STATS c = COUNT(*) BY label
            | SORT label
            """, randomBoolean())) {
            assertThat(
                getValuesList(resp),
                equalTo(
                    List.of(
                        List.of(3L, "cluster-a-blue"),
                        List.of(3L, "cluster-a-red"),
                        List.of(3L, "remote-b-blue"),
                        List.of(3L, "remote-b-red")
                    )
                )
            );
            assertCCSExecutionInfoDetailsWithShards(
                resp.getExecutionInfo(),
                Map.of(LOCAL_CLUSTER, 1, REMOTE_CLUSTER_1, 1, REMOTE_CLUSTER_2, 1)
            );
        }
    }

    /**
     * A left side that reads a remote cluster keeps the join on the coordinating cluster: the hash join's operator only runs there,
     * while the left side's rows are read on the remote clusters. With no {@code LIMIT} below it, the join would otherwise run on
     * the data nodes, before the aggregation.
     */
    public void testJoinWithRemoteLeftSideRunsOnCoordinatingCluster() {
        String join = randomFrom("LEFT OUTER", "INNER");
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(Strings.format("""
            FROM *:events
            | %s JOIN (FROM colors) ON color
            | STATS c = COUNT(*) BY label
            """, join));
        request.pragmas(AbstractEsqlIntegTestCase.randomPragmas());
        request.profile(true);
        try (EsqlQueryResponse resp = runQuery(request)) {
            Set<String> hashJoinClusters = new HashSet<>();
            Set<String> clusters = new HashSet<>();
            for (DriverProfile driver : resp.profile().drivers()) {
                // the remote clusters are named like their aliases
                String cluster = Set.of(REMOTE_CLUSTER_1, REMOTE_CLUSTER_2).contains(driver.clusterName())
                    ? driver.clusterName()
                    : LOCAL_CLUSTER;
                clusters.add(cluster);
                for (OperatorStatus operator : driver.operators()) {
                    if (operator.operator().startsWith("RowInTableLookup")) {
                        hashJoinClusters.add(cluster);
                    }
                }
            }
            assertThat(join, hashJoinClusters, equalTo(Set.of(LOCAL_CLUSTER)));
            assertThat(join, clusters, hasItem(REMOTE_CLUSTER_1));
        }
    }

    /**
     * A join whose left side reads a remote cluster runs on the coordinator, so a {@code LOOKUP JOIN} on the remote clusters can
     * only come before it. One on the coordinator can follow it.
     */
    public void testLookupJoinAroundJoinWithRemoteLeftSide() {
        String join = randomFrom("LEFT OUTER", "INNER");
        for (String query : List.of("""
            FROM *:events
            | LOOKUP JOIN color_lookup ON color
            | RENAME label AS lookup_label
            | %s JOIN (FROM colors) ON color
            | STATS c = COUNT(*) BY lookup_label, label
            | SORT lookup_label
            """, """
            FROM *:events
            | %s JOIN (FROM colors) ON color
            | RENAME label AS lookup_label
            | LOOKUP JOIN _coordinator:color_lookup ON color
            | STATS c = COUNT(*) BY label, lookup_label
            | SORT label
            """)) {
            try (EsqlQueryResponse resp = runQuery(Strings.format(query, join), randomBoolean())) {
                assertThat(
                    getValuesList(resp),
                    equalTo(List.of(List.of(6L, "local-blue", "local-blue"), List.of(6L, "local-red", "local-red")))
                );
            }
        }
    }

    /**
     * When both the local left side and a remote subquery join the same lookup index, the lookup index's scope includes the remote
     * cluster. The left side still reads only local data, so the subquery join stays on the data nodes and a later
     * {@code LOOKUP JOIN} is allowed even when the subquery has a {@code STATS}.
     */
    public void testLocalLeftLookupJoinWithRemoteSubqueryLookupJoin() {
        String join = randomFrom("LEFT OUTER", "INNER");
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(Strings.format("""
            FROM events
            | LOOKUP JOIN color_lookup ON color
            | RENAME label AS first_label
            | %s JOIN (FROM cluster-a:events | LOOKUP JOIN color_lookup ON color | STATS sub = COUNT(*) BY id) ON id
            | LOOKUP JOIN color_lookup ON color
            | KEEP id, first_label, sub, label
            | SORT id
            """, join));
        request.pragmas(AbstractEsqlIntegTestCase.randomPragmas());
        request.profile(true);
        try (EsqlQueryResponse resp = runQuery(request)) {
            List<List<Object>> expected = new ArrayList<>();
            for (int id = 1; id <= 6; id++) {
                String label = id % 2 == 1 ? "local-red" : "local-blue";
                expected.add(List.of(id, label, 1L, label));
            }
            assertThat(join, getValuesList(resp), equalTo(expected));
            Set<String> hashJoinDrivers = new HashSet<>();
            for (DriverProfile driver : resp.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    if (operator.operator().startsWith("RowInTableLookup")) {
                        hashJoinDrivers.add(driver.description());
                    }
                }
            }
            assertThat(join, hashJoinDrivers, equalTo(Set.of("data")));
        }
    }
}
