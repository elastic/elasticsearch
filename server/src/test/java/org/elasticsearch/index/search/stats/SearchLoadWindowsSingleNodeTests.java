/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.search.stats;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedNumericDocValues;
import org.elasticsearch.action.admin.indices.stats.IndicesStatsResponse;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.engine.Segment;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESSingleNodeTestCase;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

public class SearchLoadWindowsSingleNodeTests extends ESSingleNodeTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(WindowsPlugin.class);
    }

    /**
     * The windows a plugin sets on an index show in the stats of its shards, and only of its shards.
     */
    public void testTheWindowsOfAnIndexShowInItsShardStats() {
        createIndex("windowed");
        createIndex("plain");
        IndicesStatsResponse stats = indicesAdmin().prepareStats("windowed", "plain").setSearch(true).get();
        assertThat(stats.getIndex("windowed").getPrimaries().getSearch().getTotal().getWindows(), hasSize(WindowsPlugin.WINDOWS));
        assertThat(stats.getIndex("plain").getPrimaries().getSearch().getTotal().getWindows(), empty());
    }

    /**
     * A search of a shard whose segments are all in one window charges that window, with the load of the shard.
     */
    public void testASearchChargesTheWindowOfTheShard() {
        createIndex("windowed");
        for (int d = 0; d < 10; d++) {
            prepareIndex("windowed").setSource("field", "value " + d).get();
        }
        indicesAdmin().prepareRefresh("windowed").get();
        assertHitCount(client().prepareSearch("windowed").setQuery(QueryBuilders.matchQuery("field", "value")), 10);

        SearchStats.Stats total = indicesAdmin().prepareStats("windowed").setSearch(true).get().getPrimaries().getSearch().getTotal();
        List<SearchStats.WindowStats> windows = total.getWindows();
        assertThat(windows.get(WindowsPlugin.WINDOW).recentSearchLoad(), greaterThan(0.0));
        for (int w = 0; w < windows.size(); w++) {
            if (w != WindowsPlugin.WINDOW) {
                assertThat(windows.get(w), equalTo(new SearchStats.WindowStats(Integer.toString(w), 0, 0, 0)));
            }
        }
    }

    /**
     * The time a search spends on a segment goes to the segment's window, so the window the search reads gets more than its share
     * of the bytes. Here a tenth of the documents, in window 2, match, and the segment of window 0 is skipped.
     */
    public void testASearchAcrossWindowsChargesTheWindowItReads() {
        createIndex(
            "by-field",
            // two segments, which the default merge policy leaves alone
            Settings.builder().put("index.number_of_shards", 1).build(),
            "window",
            "type=long"
        );
        segment("by-field", 2, 2_000);
        segment("by-field", 0, 18_000);
        assertHitCount(client().prepareSearch("by-field").setQuery(QueryBuilders.termQuery("window", 2)).setSize(100), 2_000);

        List<SearchStats.WindowStats> windows = indicesAdmin().prepareStats("by-field")
            .setSearch(true)
            .get()
            .getPrimaries()
            .getSearch()
            .getTotal()
            .getWindows();
        double read = windows.get(2).recentSearchLoad();
        double skipped = windows.get(0).recentSearchLoad();
        // split by the segment bytes alone, the window read would get the share of the bytes of its segment
        assertThat(read / (read + skipped), greaterThan(byteShare("by-field", 0) + 1e-6));
    }

    /**
     * The share of the bytes of the single shard of {@code index} that is in its {@code ordinal}th segment, in creation order.
     */
    private double byteShare(String index, int ordinal) {
        List<Segment> segments = new ArrayList<>(
            indicesAdmin().prepareSegments(index).get().getIndices().get(index).getShards().get(0).shards()[0].getSegments()
        );
        segments.sort(Comparator.comparingLong(Segment::getGeneration));
        long total = segments.stream().mapToLong(segment -> segment.sizeInBytes).sum();
        return segments.get(ordinal).sizeInBytes / (double) total;
    }

    private void segment(String index, int window, int documents) {
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int d = 0; d < documents; d++) {
            bulk.add(prepareIndex(index).setSource("window", window));
        }
        assertNoFailures(bulk.get());
        indicesAdmin().prepareRefresh(index).get();
    }

    public static class WindowsPlugin extends Plugin {
        static final int WINDOWS = 3;
        static final int WINDOW = 1;

        @Override
        public void onIndexModule(IndexModule indexModule) {
            if (indexModule.getIndex().getName().equals("by-field")) {
                indexModule.setSearchLoadWindows(new SearchLoadWindows() {
                    @Override
                    public int count() {
                        return WINDOWS;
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
            if (indexModule.getIndex().getName().equals("windowed")) {
                indexModule.setSearchLoadWindows(new SearchLoadWindows() {
                    @Override
                    public int count() {
                        return WINDOWS;
                    }

                    @Override
                    public int windowOf(LeafReaderContext leaf) {
                        return WINDOW;
                    }
                });
            }
        }
    }
}
