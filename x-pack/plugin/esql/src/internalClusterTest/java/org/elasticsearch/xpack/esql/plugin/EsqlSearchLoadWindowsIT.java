/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedNumericDocValues;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.engine.Segment;
import org.elasticsearch.index.search.stats.SearchLoadWindows;
import org.elasticsearch.index.search.stats.SearchStats;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class EsqlSearchLoadWindowsIT extends AbstractEsqlIntegTestCase {
    private static final String INDEX = "by-field";
    private static final int WORKER_THREADS = 2;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(WindowsPlugin.class);
        return plugins;
    }

    /**
     * The time a driver spends on a segment goes to the segment's window, so the window the query reads gets more than its share
     * of the bytes. Here a tenth of the documents, in window 2, match, and the segment of window 0 is skipped.
     */
    public void testAQueryAcrossWindowsChargesTheWindowItReads() {
        internalCluster().startNode();
        createIndexAcrossWindows();
        try (var response = run("FROM " + INDEX + " | WHERE window == 2 | KEEP window | LIMIT 2000")) {
            assertNotNull(response);
        }

        List<SearchStats.WindowStats> windows = windows();
        double read = windows.get(2).recentSearchLoad();
        double skipped = windows.get(0).recentSearchLoad();
        // split by the segment bytes alone, the window read would get the share of the bytes of its segment
        assertThat(read / (read + skipped), greaterThan(byteShare(0) + 1e-6));
    }

    /**
     * The share of the bytes of the single shard of {@code INDEX} that is in its {@code ordinal}th segment, in creation order.
     */
    private double byteShare(int ordinal) {
        List<Segment> segments = new ArrayList<>(
            indicesAdmin().prepareSegments(INDEX).get().getIndices().get(INDEX).getShards().get(0).shards()[0].getSegments()
        );
        segments.sort(Comparator.comparingLong(Segment::getGeneration));
        long total = segments.stream().mapToLong(segment -> segment.sizeInBytes).sum();
        return segments.get(ordinal).sizeInBytes / (double) total;
    }

    /**
     * Waiting isn't split between windows: a query whose slices of both windows wait behind busy workers waited on each of them
     * for the whole time.
     */
    public void testAQueryWaitingOnBothWindowsWaitsOnEach() throws Exception {
        String dataNode = internalCluster().startNode(
            Settings.builder().put(EsqlPlugin.ESQL_WORKER_THREAD_POOL_SIZE.getKey(), WORKER_THREADS).build()
        );
        createIndexAcrossWindows();
        // notes the windows of the shard's segments
        try (var response = run("FROM " + INDEX + " | LIMIT 1")) {
            assertNotNull(response);
        }

        Executor workers = internalCluster().getInstance(ThreadPool.class, dataNode).executor(EsqlPlugin.computePool());
        CountDownLatch blocked = new CountDownLatch(WORKER_THREADS);
        CountDownLatch release = new CountDownLatch(1);
        for (int i = 0; i < WORKER_THREADS; i++) {
            workers.execute(() -> {
                blocked.countDown();
                safeAwait(release);
            });
        }
        safeAwait(blocked);
        SearchService searchService = internalCluster().getInstance(SearchService.class, dataNode);
        ActionFuture<EsqlQueryResponse> future = client().execute(
            EsqlQueryAction.INSTANCE,
            syncEsqlQueryRequest("FROM " + INDEX + " | STATS c = COUNT(window) BY window")
        );
        try {
            assertBusy(() -> assertThat(searchService.queryScheduler().queries(), equalTo(1)));
        } finally {
            release.countDown();
        }
        future.actionGet().close();

        SearchStats.Stats total = indicesAdmin().prepareStats(INDEX).setSearch(true).get().getPrimaries().getSearch().getTotal();
        assertThat(total.getSearchWaitingRate(), greaterThan(0.0));
        // the waiting isn't split: each window with work gets all of it
        assertThat(
            total.getWindows().get(0).recentSearchWaiting(),
            closeTo(total.getSearchWaitingRate(), total.getSearchWaitingRate() * 1e-9)
        );
        assertThat(
            total.getWindows().get(2).recentSearchWaiting(),
            closeTo(total.getSearchWaitingRate(), total.getSearchWaitingRate() * 1e-9)
        );
    }

    private void createIndexAcrossWindows() {
        // two segments, which the default merge policy leaves alone
        assertAcked(prepareCreate(INDEX).setSettings(indexSettings(1, 0)).setMapping("window", "type=long"));
        segment(2, 2_000);
        segment(0, 18_000);
    }

    private static List<SearchStats.WindowStats> windows() {
        return indicesAdmin().prepareStats(INDEX).setSearch(true).get().getPrimaries().getSearch().getTotal().getWindows();
    }

    private void segment(int window, int documents) {
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int d = 0; d < documents; d++) {
            bulk.add(prepareIndex(INDEX).setSource("window", window));
        }
        assertNoFailures(bulk.get());
        indicesAdmin().prepareRefresh(INDEX).get();
    }

    public static class WindowsPlugin extends Plugin {
        @Override
        public void onIndexModule(IndexModule indexModule) {
            if (indexModule.getIndex().getName().equals(INDEX)) {
                indexModule.setSearchLoadWindows(new SearchLoadWindows() {
                    @Override
                    public int count() {
                        return 3;
                    }

                    @Override
                    public int windowOf(LeafReaderContext leaf) {
                        // the window of the segment's first document, since each segment holds one window
                        try {
                            SortedNumericDocValues values = leaf.reader().getSortedNumericDocValues("window");
                            return values != null && values.advanceExact(0) ? (int) values.nextValue() : 0;
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    }
                });
            }
        }
    }
}
