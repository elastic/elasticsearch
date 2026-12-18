/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.searchablesnapshots.heappressure;

import org.elasticsearch.client.Request;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.repositories.fs.FsRepository;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.TestRule;

import java.io.IOException;

/**
 * Partially mounted indices open a new reader for each search of a shard that no other search has open, and the request cache serves
 * them across readers. A cached result that keeps the search context of its shard alive therefore keeps a reader of its own alive, one
 * per shard of each held search, which together are more than the data node's heap.
 */
public class PartiallyMountedRequestCacheHitHeapPressureIT extends RequestCacheHitHeapPressureTestCase {

    private static final String REPOSITORY = "repository";
    private static final String SNAPSHOT = "snapshot";

    private static final TemporaryFolder repositoryDirectory = new TemporaryFolder();

    private static final ElasticsearchCluster cluster = requestCacheCluster().setting(
        "path.repo",
        PartiallyMountedRequestCacheHitHeapPressureIT::repositoryPath
    ).build();

    @ClassRule
    public static final TestRule ruleChain = RuleChain.outerRule(repositoryDirectory).around(cluster);

    @SuppressForbidden(reason = "TemporaryFolder only has io.File methods, not nio.File")
    private static String repositoryPath() {
        return repositoryDirectory.getRoot().getPath();
    }

    @Override
    protected ElasticsearchCluster cluster() {
        return cluster;
    }

    @Override
    protected String copySourceIndex() throws IOException {
        registerRepository(REPOSITORY, FsRepository.TYPE, true, Settings.builder().put("location", repositoryPath()).build());
        createSnapshot(REPOSITORY, SNAPSHOT, true);
        // Only the mounted copies stay, so that no shard has a reader open between searches.
        deleteIndex(SOURCE_INDEX);
        for (int i = 0; i < INDICES; i++) {
            String index = "partial-" + i;
            Request mount = new Request("POST", "/_snapshot/" + REPOSITORY + "/" + SNAPSHOT + "/_mount");
            mount.addParameter("storage", "shared_cache");
            mount.addParameter("wait_for_completion", "true");
            mount.setJsonEntity(Strings.format("{\"index\": \"%s\", \"renamed_index\": \"%s\"}", SOURCE_INDEX, index));
            client().performRequest(mount);
            ensureGreen(index);
        }
        return "partial-*";
    }
}
