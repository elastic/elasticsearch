/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.single_node;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.junit.ClassRule;

import java.io.IOException;

/**
 * {@code DATASET} on a node with federation enabled but the function's feature flag off. The flag is on by
 * default on a snapshot build, so the cluster turns it off explicitly, which makes this discriminate on every build
 * where federation is available: were the function registered without its flag, the call would reach it and be
 * answered by it instead. On a Windows release build federation is unavailable whatever the setting, so this passes
 * there regardless.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class DatasetFunctionFlagOffRestIT extends ESRestTestCase {

    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.testCluster(
        spec -> spec.systemProperty("es.esql_dataset_function_feature_flag_enabled", "false")
    );

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    public void testDatasetFunctionIsUnregisteredWithoutItsFlag() throws IOException {
        AbstractFederationUnavailableRestTestCase.assertDatasetFunctionUnregistered();
    }
}
