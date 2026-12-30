/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.reshard;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.stateless.reshard.SplitSourceService.RESHARD_SPLIT_DELETE_UNOWNED_GRACE_PERIOD;
import static org.hamcrest.Matchers.equalTo;

/**
 * Tests that resharding operations are resilient in presence of failures.
 */
public class StatelessReshardDisruptionIT extends StatelessReshardDisruptionBaseIT {
    public void testReshardWithDisruption() throws InterruptedException, ExecutionException {
        var masterNode = startMasterOnlyNode();

        String dedicatedCoordinatorNode = startSearchNode();
        // Exclude coordinator from allocation.
        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setPersistentSettings(Settings.builder().put("cluster.routing.allocation.exclude._name", dedicatedCoordinatorNode))
            .get();

        int shards = randomIntBetween(1, 5);

        // At least two of each role so we still have usable nodes when `ISOLATE_NODE` disruption is applied.
        int indexNodes = randomIntBetween(2, shards * 2);
        startIndexNodes(indexNodes);
        int searchNodes = randomIntBetween(2, shards * 2);
        startSearchNodes(searchNodes);

        int clusterSize = 1 + 1 + indexNodes + searchNodes;
        ensureStableCluster(clusterSize);

        final String indexName = randomIndexName();
        createIndex(indexName, indexSettings(shards, 1).build());
        ensureGreen(indexName);
        Index index = resolveIndex(indexName);

        checkNumberOfShardsSetting(indexName, shards);

        var multiple = 2;

        final int numDocs = randomIntBetween(10, 100);
        indexDocs(indexName, numDocs);

        refresh(indexName);

        var initialSearch = prepareSearch(indexName).setAllowPartialSearchResults(false)
            .setQuery(QueryBuilders.matchAllQuery())
            .setTrackTotalHits(true)
            .setSize(numDocs * 2);
        assertResponse(initialSearch, r -> assertEquals(numDocs, r.getHits().getTotalHits().value()));

        try (var disruptionExecutorService = Executors.newSingleThreadExecutor()) {
            logger.info("--> start inducing failures");

            var failuresStarted = new CountDownLatch(1);
            var stop = new AtomicBoolean(false);
            var disruptionFuture = disruptionExecutorService.submit(() -> {
                failuresStarted.countDown();
                do {
                    Failure randomFailure = randomFrom(Failure.values());
                    try {
                        induceFailure(randomFailure, index, dedicatedCoordinatorNode);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                } while (stop.get() == false);
            });

            failuresStarted.await();

            try {
                logger.info("--> resharding an index [{}] under disruption", indexName);
                client(masterNode).execute(TransportReshardAction.TYPE, new ReshardIndexRequest(indexName)).actionGet(TEST_REQUEST_TIMEOUT);
                waitForReshardCompletion(index);
                logger.info("--> done resharding an index [{}]", indexName);
            } finally {
                stop.set(true);
                disruptionFuture.get();
            }

            checkNumberOfShardsSetting(indexName, shards * multiple);

            ensureGreen(indexName);

            // All documents are present.
            var search = prepareSearch(indexName).setAllowPartialSearchResults(false)
                .setQuery(QueryBuilders.matchAllQuery())
                .setTrackTotalHits(true)
                .setSize(numDocs * 2);
            assertResponse(search, r -> assertEquals(numDocs, r.getHits().getTotalHits().value()));
        }
    }

    @Override
    protected boolean addMockFsRepository() {
        // Use FS repository because it supports blob copy
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), AddSettingPlugin.class);
    }

    /** Registers the test-only setting for retrying split requests to a source shard. */
    public static class AddSettingPlugin extends Plugin {
        @Override
        public List<Setting<?>> getSettings() {
            return List.of(SplitTargetService.RESOLVE_SOURCE_SHARD_TIMEOUT, SplitTargetService.START_SPLIT_RETRY_TIMEOUT);
        }
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings()
            // These tests are not performing writes and do not need the grace period.
            .put(RESHARD_SPLIT_DELETE_UNOWNED_GRACE_PERIOD.getKey(), TimeValue.ZERO)
            // If the source moves, retry with its new location before the test cluster health wait times out.
            .put(SplitTargetService.RESOLVE_SOURCE_SHARD_TIMEOUT.getKey(), TimeValue.timeValueSeconds(5))
            .put(SplitTargetService.START_SPLIT_RETRY_TIMEOUT.getKey(), TimeValue.timeValueSeconds(5));
    }

    private static void checkNumberOfShardsSetting(String indexName, int expected_shards) {
        assertThat(
            IndexMetadata.INDEX_NUMBER_OF_SHARDS_SETTING.get(
                client().admin()
                    .indices()
                    .prepareGetSettings(TEST_REQUEST_TIMEOUT, indexName)
                    .execute()
                    .actionGet()
                    .getIndexToSettings()
                    .get(indexName)
            ),
            equalTo(expected_shards)
        );
    }

    private void waitForReshardCompletion(Index index) {
        awaitClusterState((state) -> state.metadata().findIndex(index).get().getReshardingMetadata() == null);
    }
}
