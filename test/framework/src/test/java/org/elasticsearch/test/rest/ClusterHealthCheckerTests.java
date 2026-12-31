/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test.rest;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.junit.After;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;

public class ClusterHealthCheckerTests extends ESTestCase {

    // A real ElasticsearchCluster starts Elasticsearch processes; mock it, since only its identity and checkHealth are used here
    private static final ElasticsearchCluster CLUSTER = mock(ElasticsearchCluster.class);
    private static final ElasticsearchCluster LOCAL_CLUSTER = mock(ElasticsearchCluster.class);
    private static final ElasticsearchCluster REMOTE_CLUSTER = mock(ElasticsearchCluster.class);

    static class NoClusterSuite extends ESRestTestCase {}

    // package private, like some real suites, so the rule field is not accessible from ClusterHealthChecker without opening it up
    static class SingleClusterSuite extends ESRestTestCase {
        @ClassRule
        public static final ElasticsearchCluster cluster = CLUSTER;
    }

    static class InheritedClusterSuite extends SingleClusterSuite {}

    static class ChainedClusterSuite extends ESRestTestCase {
        @ClassRule
        public static final TestRule clusterRule = RuleChain.outerRule(REMOTE_CLUSTER).around(LOCAL_CLUSTER);
    }

    @After
    public void resetClusters() {
        reset(CLUSTER, LOCAL_CLUSTER, REMOTE_CLUSTER);
    }

    public void testNoClusters() {
        assertThat(ClusterHealthChecker.clusters(NoClusterSuite.class), empty());
    }

    public void testFindsClassRuleCluster() {
        assertThat(ClusterHealthChecker.clusters(SingleClusterSuite.class), contains(CLUSTER));
    }

    public void testFindsInheritedCluster() {
        assertThat(ClusterHealthChecker.clusters(InheritedClusterSuite.class), contains(CLUSTER));
    }

    public void testFindsChainedClusters() {
        assertThat(ClusterHealthChecker.clusters(ChainedClusterSuite.class), contains(LOCAL_CLUSTER, REMOTE_CLUSTER));
    }

    public void testReusesClustersForSameSuite() {
        List<ElasticsearchCluster> first = ClusterHealthChecker.clusters(ChainedClusterSuite.class);
        assertThat(ClusterHealthChecker.clusters(ChainedClusterSuite.class), sameInstance(first));
    }

    public void testFindsClustersAgainForDifferentSuite() {
        List<ElasticsearchCluster> first = ClusterHealthChecker.clusters(SingleClusterSuite.class);
        assertThat(ClusterHealthChecker.clusters(ChainedClusterSuite.class), contains(LOCAL_CLUSTER, REMOTE_CLUSTER));
        List<ElasticsearchCluster> again = ClusterHealthChecker.clusters(SingleClusterSuite.class);
        assertThat(again, not(sameInstance(first)));
        assertThat(again, equalTo(first));
    }

    public void testCheckHealthPassesForHealthyClusters() throws IOException {
        ClusterHealthChecker.checkHealth(ChainedClusterSuite.class);
    }

    public void testCheckHealthReportsDeadNode() throws IOException {
        IOException deadNode = new IOException("node [local-0] has died");
        doThrow(deadNode).when(LOCAL_CLUSTER).checkHealth();
        IOException thrown = expectThrows(IOException.class, () -> ClusterHealthChecker.checkHealth(ChainedClusterSuite.class));
        assertThat(thrown, sameInstance(deadNode));
    }
}
