/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcherDynamicSettings;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcherMetrics;
import org.elasticsearch.xpack.stateless.commits.ClosedShardService;
import org.elasticsearch.xpack.stateless.reshard.ReshardSearchFilters;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * Verifies that {@link SearchEngine} defers resharding unowned-document bitset warming until
 * {@link SearchEngine#enableReshardReaderWarming()} or {@link SearchEngine#afterRecovery()} runs.
 */
public class SearchEngineReshardWarmingTests extends AbstractEngineTestCase {

    private final AtomicInteger reshardWarmingCalls = new AtomicInteger();

    @Override
    public String[] tmpPaths() {
        // cache requires a single data path
        return new String[] { createTempDir().toAbsolutePath().toString() };
    }

    @Override
    protected SearchEngine newSearchEngineSubclass(
        EngineConfig searchConfig,
        ClusterSettings clusterSettings,
        NodeEnvironment nodeEnvironment
    ) {
        ReshardSearchFilters reshardSearchFilters = new ReshardSearchFilters(Settings.EMPTY);
        return new SearchEngine(
            searchConfig,
            new ClosedShardService(),
            sharedBlobCacheService,
            clusterSettings,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            newMergeBlobRegionPrefetchRunner(searchConfig.getThreadPool()),
            new SearchCommitPrefetcherDynamicSettings(clusterSettings),
            newReaderHeapBreaker(),
            StatelessReaderHeapMetrics.NOOP,
            reshardSearchFilters,
            SearchCommitPrefetcherMetrics.NOOP
        ) {
            @Override
            public void warmReaderCacheAfterResharding() {
                reshardWarmingCalls.incrementAndGet();
                super.warmReaderCacheAfterResharding();
            }

            @Override
            public void close() throws IOException {
                try {
                    super.close();
                } finally {
                    IOUtils.close(searchConfig.getStore()::decRef, nodeEnvironment, reshardSearchFilters);
                }
            }
        };
    }

    public void testReshardWarmingDeferredUntilEnabled() throws IOException {
        assertReshardWarmingDeferred(true);
    }

    public void testReshardWarmingDeferredUntilAfterRecoveryFallback() throws IOException {
        assertReshardWarmingDeferred(false);
    }

    private void assertReshardWarmingDeferred(boolean enableExplicitly) throws IOException {
        final var indexConfig = indexConfig();
        final var searchTaskQueue = new DeterministicTaskQueue();

        try (var indexEngine = newIndexEngine(indexConfig)) {
            indexEngine.index(randomDoc("1"));
            indexEngine.flush();

            try (var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)) {
                assertThat(reshardWarmingCalls.get(), equalTo(0));

                final var initialCommit = searchEngine.getCurrentPrimaryTermAndGeneration();
                indexEngine.index(randomDoc("2"));
                indexEngine.flush();
                notifyCommits(indexEngine, searchEngine);
                searchTaskQueue.runAllRunnableTasks();
                assertThat(searchEngine.getCurrentPrimaryTermAndGeneration(), not(equalTo(initialCommit)));
                assertThat(reshardWarmingCalls.get(), equalTo(0));

                if (enableExplicitly) {
                    searchEngine.enableReshardReaderWarming();
                    assertThat(reshardWarmingCalls.get(), equalTo(1));
                    // Repeated calls and afterRecovery() are idempotent no-ops.
                    searchEngine.enableReshardReaderWarming();
                    searchEngine.afterRecovery();
                    assertThat(reshardWarmingCalls.get(), equalTo(1));
                } else {
                    // afterRecovery() acts as a fallback if enableReshardReaderWarming() was not called earlier.
                    searchEngine.afterRecovery();
                    assertThat(reshardWarmingCalls.get(), equalTo(1));
                }

                final var afterRecoveryCommit = searchEngine.getCurrentPrimaryTermAndGeneration();
                indexEngine.index(randomDoc("3"));
                indexEngine.flush();
                notifyCommits(indexEngine, searchEngine);
                searchTaskQueue.runAllRunnableTasks();
                assertThat(searchEngine.getCurrentPrimaryTermAndGeneration(), not(equalTo(afterRecoveryCommit)));
                assertThat(reshardWarmingCalls.get(), equalTo(2));
            }
        }

        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }
}
