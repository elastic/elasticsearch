/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.searchablesnapshots.heappressure;

import org.elasticsearch.client.Request;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.junit.ClassRule;

import java.io.IOException;

/**
 * Regular indices keep one reader per shard open, which every search shares, and the request cache only serves a search that has that
 * very reader. A cached result that keeps the search context of its shard alive keeps no reader alive that the shard would not keep
 * anyway, only the context itself.
 */
public class RegularIndexRequestCacheHitHeapPressureIT extends RequestCacheHitHeapPressureTestCase {

    @ClassRule
    public static ElasticsearchCluster cluster = requestCacheCluster().build();

    @Override
    protected ElasticsearchCluster cluster() {
        return cluster;
    }

    @Override
    protected String copySourceIndex() throws IOException {
        updateIndexSettings(SOURCE_INDEX, Settings.builder().put("index.blocks.write", true));
        for (int i = 0; i < INDICES; i++) {
            String index = "regular-" + i;
            Request clone = new Request("POST", "/" + SOURCE_INDEX + "/_clone/" + index);
            clone.setJsonEntity("""
                {"settings": {"index.number_of_replicas": 0}}""");
            client().performRequest(clone);
            ensureGreen(index);
        }
        // Only the copies stay, so that the data node has as many shards as with partially mounted indices.
        deleteIndex(SOURCE_INDEX);
        return "regular-*";
    }
}
