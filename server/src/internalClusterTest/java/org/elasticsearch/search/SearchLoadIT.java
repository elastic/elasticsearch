/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search;

import org.elasticsearch.action.admin.indices.stats.CommonStatsFlags;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.TaskExecutionTimeTrackingEsThreadPoolExecutor;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.search.stats.SearchStats;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.TestSystemIndexDescriptor;
import org.elasticsearch.indices.TestSystemIndexPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.Collection;
import java.util.Set;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * The time of the tasks a search runs on a data node, its shard phases, the segment searches they fork and the partial
 * reduces of their results, is the search load of the shards it searches.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class SearchLoadIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), TestSystemIndexPlugin.class);
    }

    public void testShardTasksChargeTheShardsTheySearch() throws Exception {
        String dataNode = internalCluster().startNode(
            Settings.builder()
                // no reaper of search contexts on the search pool while the searches run
                .put(SearchService.KEEPALIVE_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1))
                // segments searched in parallel, however small: with 4 threads a slice needs a quarter of the shard's documents,
                // less than each of its 3 segments holds
                .put(SearchService.MINIMUM_DOCS_PER_SLICE.getKey(), 1)
                .put("thread_pool.search.size", 4)
        );
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        // more shards on the data node than the batched reduce size, so it reduces their results in a task of its own
        createIndex("searched", indexSettings(between(3, 5), 0).build());
        createIndex("other", indexSettings(1, 0).build());
        // a refresh after each round, so each shard has several segments to search in parallel
        for (int segment = 0; segment < 3; segment++) {
            BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            for (int i = 0; i < 500; i++) {
                bulk.add(prepareIndex(randomFrom("searched", "other")).setSource("k", "k" + (i % 10), "v", i));
            }
            assertNoFailures(bulk.get());
        }
        ThreadPool threadPool = internalCluster().getInstance(ThreadPool.class, dataNode);
        var search = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor(ThreadPool.Names.SEARCH);
        long attributedBefore = search.getAttributedTaskExecutionTime();
        long totalBefore = search.getTotalTaskExecutionTime();
        long chargedBefore = chargedToShards(dataNode);

        for (int i = between(1, 5); i > 0; i--) {
            // sorted by score, since sorting on a field searches segments one after the other
            var request = client(coordinator).prepareSearch("searched")
                .setQuery(QueryBuilders.rangeQuery("v").gte(between(0, 50)))
                .setSize(10)
                .setBatchedReduceSize(2);
            if (randomBoolean()) {
                request.addAggregation(AggregationBuilders.terms("k").field("k.keyword"));
            }
            var response = request.get();
            try {
                assertNoFailures(response);
            } finally {
                response.decRef();
            }
        }

        assertBusy(() -> {
            long total = search.getTotalTaskExecutionTime() - totalBefore;
            assertThat(total, greaterThan(0L));
            // every task is charged, and charged once
            assertThat(search.getAttributedTaskExecutionTime() - attributedBefore, equalTo(total));
            assertThat(chargedToShards(dataNode) - chargedBefore, equalTo(total));
        });
        assertThat(searchLoad("searched"), greaterThan(0.0));
        assertCpuIsPartOfTheLoad("searched");
        assertThat(searchLoad("other"), equalTo(0.0));
    }

    /**
     * The merges and the final reduce of a search run on the node that coordinates it, which holds no shard of the indices. They are
     * charged to the indices of the search on that node, and reported with its stats, and the node of the shards charges none.
     */
    public void testCoordinatorWorkChargesTheIndicesOfTheSearch() throws Exception {
        assertCoordinatorWorkChargesTheIndicesOfTheSearch(true);
    }

    /**
     * Without the batched query phase the coordinator merges the results of each shard, and charges each merge to the indices
     * of the results it took in.
     */
    public void testCoordinatorMergesOfShardResultsChargeTheIndicesTheyTookIn() throws Exception {
        assertCoordinatorWorkChargesTheIndicesOfTheSearch(false);
    }

    private void assertCoordinatorWorkChargesTheIndicesOfTheSearch(boolean batched) throws Exception {
        // a short half-life, so the small time of a few merges is a rate that does not round to nothing
        String dataNode = internalCluster().startNode(Settings.builder().put("thread_pool.search.size", 4));
        String coordinator = internalCluster().startCoordinatingOnlyNode(
            Settings.builder()
                .put("indices.stats.recent_read_load.half_life", "1s")
                .put(SearchService.BATCHED_QUERY_PHASE.getKey(), batched)
                .build()
        );
        createIndex("searched", indexSettings(3, 0).build());
        createIndex("other", indexSettings(1, 0).build());
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < 1000; i++) {
            bulk.add(prepareIndex(i % 2 == 0 ? "searched" : "other").setSource("k", "k" + (i % 10), "v", i));
        }
        assertNoFailures(bulk.get());

        for (int i = 0; i < 200; i++) {
            var response = client(coordinator).prepareSearch("searched", "other")
                .setSize(10)
                .setBatchedReduceSize(2)
                .addAggregation(AggregationBuilders.terms("k").field("k.keyword"))
                .get();
            try {
                assertNoFailures(response);
            } finally {
                response.decRef();
            }
        }

        var coordinatorLoad = internalCluster().getInstance(IndicesService.class, coordinator).coordinatorSearchLoad();
        var charged = coordinatorLoad.stats();
        var searched = internalCluster().clusterService(coordinator).state().metadata().getProject().index("searched").getIndex();
        var other = internalCluster().clusterService(coordinator).state().metadata().getProject().index("other").getIndex();
        assertThat(charged.keySet(), equalTo(Set.of(searched, other)));
        assertThat(charged.get(searched).getCoordinatorLoadRate(), greaterThan(0.0));
        assertThat(charged.get(other).getCoordinatorLoadRate(), greaterThan(0.0));
        if (batched) {
            // the coordination work is split by shards: three and one
            assertThat(charged.get(searched).getCoordinatorLoadRate() / charged.get(other).getCoordinatorLoadRate(), closeTo(3.0, 0.05));
        }
        assertThat(coordinatorLoad.unattributed().getCoordinatorLoadRate(), equalTo(0.0));
        assertThat(
            "the data node coordinates nothing",
            internalCluster().getInstance(IndicesService.class, dataNode).coordinatorSearchLoad().stats().isEmpty(),
            equalTo(true)
        );

        // reported with the stats of the node in total, and per index when asked for
        var nodeStats = clusterAdmin().prepareNodesStats(coordinator).setIndices(true).get().getNodes().get(0).getIndices();
        assertThat(nodeStats.getSearch().getTotal().getCoordinatorLoadRate(), greaterThan(0.0));
        assertThat(nodeStats.getStatsByIndex().isEmpty(), equalTo(true));
        var perIndex = clusterAdmin().prepareNodesStats(coordinator)
            .setIndices(new CommonStatsFlags(CommonStatsFlags.Flag.Search, CommonStatsFlags.Flag.CoordinatorLoad))
            .get()
            .getNodes()
            .get(0)
            .getIndices();
        assertThat(perIndex.getStatsByIndex().keySet(), equalTo(Set.of(searched, other)));
        assertThat(perIndex.getStatsByIndex().get(searched).search.getTotal().getCoordinatorLoadRate(), greaterThan(0.0));
        assertThat(perIndex.getProjectId(searched), equalTo(ProjectId.DEFAULT));
    }

    /**
     * Searches on system indices are not measured.
     */
    public void testSearchesOnSystemIndicesAreNotMeasured() throws Exception {
        internalCluster().startNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        assertThat(
            prepareIndex(TestSystemIndexDescriptor.INDEX_NAME).setSource("k", "v")
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .get()
                .status()
                .getStatus(),
            equalTo(201)
        );
        ensureGreen();
        for (int i = 0; i < 20; i++) {
            var response = client(coordinator).prepareSearch(TestSystemIndexDescriptor.INDEX_NAME).get();
            try {
                assertNoFailures(response);
                assertThat(response.getHits().getTotalHits().value(), equalTo(1L));
            } finally {
                response.decRef();
            }
        }
        var coordinatorLoad = internalCluster().getInstance(IndicesService.class, coordinator).coordinatorSearchLoad();
        assertThat(coordinatorLoad.stats().isEmpty(), equalTo(true));
        assertThat(coordinatorLoad.totalChargedNanos(), equalTo(0L));
    }

    /**
     * A search reports the load of its shard phases.
     */
    public void testSearchReportsTheLoadItsShardsWereCharged() throws Exception {
        assertSearchReportsTheLoadItsShardsWereCharged(Settings.EMPTY, false, 0);
    }

    /**
     * The reported load includes parallel segment searches and the merge on the data node.
     */
    public void testSearchReportsTheLoadOfParallelSegmentsAndMerges() throws Exception {
        assertSearchReportsTheLoadItsShardsWereCharged(
            Settings.builder().put(SearchService.MINIMUM_DOCS_PER_SLICE.getKey(), 1).put("thread_pool.search.size", 4).build(),
            true,
            10
        );
    }

    /**
     * With no hits, only the query phase runs.
     */
    private void assertSearchReportsTheLoadItsShardsWereCharged(Settings dataNodeSettings, boolean batched, int size) throws Exception {
        String dataNode = internalCluster().startNode(
            Settings.builder()
                .put(dataNodeSettings)
                // no reaper of search contexts on the search pool while the search runs
                .put(SearchService.KEEPALIVE_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1))
        );
        String coordinator = internalCluster().startCoordinatingOnlyNode(
            Settings.builder().put(SearchService.BATCHED_QUERY_PHASE.getKey(), batched).build()
        );
        createIndex("searched", indexSettings(between(1, 5), 0).build());
        for (int segment = 0; segment < 3; segment++) {
            BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            for (int i = 0; i < 500; i++) {
                bulk.add(prepareIndex("searched").setSource("k", "k" + (i % 10), "v", i));
            }
            assertNoFailures(bulk.get());
        }
        ThreadPool threadPool = internalCluster().getInstance(ThreadPool.class, dataNode);
        var search = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor(ThreadPool.Names.SEARCH);
        long totalBefore = search.getTotalTaskExecutionTime();
        long chargedBefore = chargedToShards(dataNode);

        var response = client(coordinator).prepareSearch("searched")
            .setQuery(QueryBuilders.rangeQuery("v").gte(between(0, 50)))
            .setSize(size)
            .setBatchedReduceSize(2)
            .get();
        SearchLoadMetrics reported;
        try {
            assertNoFailures(response);
            reported = (SearchLoadMetrics) response.getDirectoryMetrics().metrics(SearchLoadMetrics.NAME);
        } finally {
            response.decRef();
        }

        assertThat(reported.loadNanos(), greaterThan(0L));
        assertThat(reported.cpuNanos(), lessThanOrEqualTo(reported.loadNanos()));
        // the shards are also charged after the results leave
        assertBusy(() -> assertThat(chargedToShards(dataNode) - chargedBefore, equalTo(search.getTotalTaskExecutionTime() - totalBefore)));
        assertThat(reported.loadNanos(), lessThanOrEqualTo(chargedToShards(dataNode) - chargedBefore));
    }

    private static long chargedToShards(String node) {
        long charged = 0;
        for (IndexService indexService : internalCluster().getInstance(IndicesService.class, node)) {
            for (IndexShard shard : indexService) {
                charged += shard.shardSearchStats().totalSearchLoadNanos();
            }
        }
        return charged;
    }

    /**
     * The CPU time charged to {@code index} is part of its search load.
     */
    private static void assertCpuIsPartOfTheLoad(String index) {
        SearchStats.Stats stats = indicesAdmin().prepareStats(index)
            .setSearch(true)
            .get()
            .getIndex(index)
            .getTotal()
            .getSearch()
            .getTotal();
        assertThat(stats.getSearchCpuRate(), greaterThan(0.0));
        assertThat(stats.getSearchCpuRate(), lessThanOrEqualTo(stats.getSearchLoadRate()));
    }

    private static double searchLoad(String index) {
        return indicesAdmin().prepareStats(index)
            .setSearch(true)
            .get()
            .getIndex(index)
            .getTotal()
            .getSearch()
            .getTotal()
            .getSearchLoadRate();
    }
}
