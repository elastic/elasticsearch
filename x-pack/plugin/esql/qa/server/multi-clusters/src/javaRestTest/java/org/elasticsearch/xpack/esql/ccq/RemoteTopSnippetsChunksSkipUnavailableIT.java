/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.ccq;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

/**
 * {@link RemoteTopSnippetsChunksIT} with {@code skip_unavailable=false}, which can't be changed once the cluster has started.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class RemoteTopSnippetsChunksSkipUnavailableIT extends RemoteTopSnippetsChunksIT {
    static ElasticsearchCluster localCluster = Clusters.localCluster(remoteCluster, false);

    @ClassRule
    public static TestRule clusterRule = RuleChain.outerRule(remoteCluster).around(localCluster);

    @Override
    protected String getTestRestCluster() {
        return localCluster.getHttpAddresses();
    }
}
