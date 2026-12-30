/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.search.stats;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.store.Directory;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class ShardSearchStatsTests extends ESTestCase {
    private static final String WINDOW_FIELD = "window";

    /**
     * A shard whose segments are all in one window gives all its load to that window.
     */
    public void testAShardInOneWindowGivesItAllItsLoad() throws IOException {
        try (Directory dir = newDirectory()) {
            segments(dir, new int[][] { { 1, 30 }, { 1, 10 } });
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                ShardSearchStats stats = withWindows(3, new AtomicInteger());
                long now = System.nanoTime();
                stats.observeReader(reader, true, now);
                stats.accumulateSearchLoad(1_000_000, 400_000, now);
                stats.accumulateSearchWaiting(500_000, now);

                SearchStats.Stats total = stats.stats().getTotal();
                List<SearchStats.WindowStats> windows = total.getWindows();
                assertThat(windows.get(1).recentSearchLoad(), closeTo(total.getSearchLoadRate(), 1e-12));
                assertThat(windows.get(1).recentSearchCpu(), closeTo(total.getSearchCpuRate(), 1e-12));
                assertThat(windows.get(1).recentSearchWaiting(), closeTo(total.getSearchWaitingRate(), 1e-12));
                assertThat(windows.get(0), equalTo(new SearchStats.WindowStats("0", 0, 0, 0)));
                assertThat(windows.get(2), equalTo(new SearchStats.WindowStats("2", 0, 0, 0)));
            }
        }
    }

    /**
     * What a search says it read from each window splits its load even before any segment is noted. Load with nothing to split by
     * goes to window 0.
     */
    public void testWhatASearchReadSplitsItsLoadWithoutNotedSegments() {
        ShardSearchStats stats = withWindows(3, new AtomicInteger());
        long now = System.nanoTime();
        stats.accumulateSearchLoad(1_000_000, 0, now, new long[] { 0, 1, 3 });
        stats.accumulateSearchLoad(1_000_000, 0, now);

        List<SearchStats.WindowStats> windows = stats.stats().getTotal().getWindows();
        // the second charge has nothing to split by, so it goes to window 0
        assertThat(windows.get(2).recentSearchLoad(), closeTo(3 * windows.get(1).recentSearchLoad(), 1e-12));
        assertThat(windows.get(0).recentSearchLoad(), greaterThan(0.0));
        assertThat(windows.get(1).recentSearchLoad(), greaterThan(0.0));
    }

    /**
     * The load no segment accounts for is split by the bytes of the segments in each window, so the windows still add up to the
     * totals.
     */
    public void testAShardAcrossWindowsSplitsByDocuments() throws IOException {
        try (Directory dir = newDirectory()) {
            segments(dir, new int[][] { { 0, 30 }, { 2, 10 } });
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                ShardSearchStats stats = withWindows(3, new AtomicInteger());
                long now = System.nanoTime();
                stats.observeReader(reader, true, now);
                stats.accumulateSearchLoad(1_000_000, 400_000, now);

                SearchStats.Stats total = stats.stats().getTotal();
                List<SearchStats.WindowStats> windows = total.getWindows();
                assertThat(
                    windows.get(0).recentSearchLoad(),
                    closeTo(windows.get(2).recentSearchLoad() * bytesOf(reader, 0) / bytesOf(reader, 1), 1e-9)
                );
                assertThat(windows.get(1), equalTo(new SearchStats.WindowStats("1", 0, 0, 0)));
                assertThat(
                    windows.get(0).recentSearchLoad() + windows.get(2).recentSearchLoad(),
                    closeTo(total.getSearchLoadRate(), 1e-12)
                );
                assertThat(windows.get(0).recentSearchCpu() + windows.get(2).recentSearchCpu(), closeTo(total.getSearchCpuRate(), 1e-12));
                for (SearchStats.WindowStats window : windows) {
                    assertThat(window.recentSearchCpu(), lessThanOrEqualTo(window.recentSearchLoad()));
                }
            }
        }
    }

    /**
     * Load that nothing places in a window, like that of a reader without segments, goes to window 0.
     */
    public void testLoadNothingPlacesGoesToWindowZero() throws IOException {
        try (Directory dir = newDirectory()) {
            new IndexWriter(dir, new IndexWriterConfig()).close();
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                ShardSearchStats stats = withWindows(3, new AtomicInteger());
                long now = System.nanoTime();
                stats.observeReader(reader, true, now);
                stats.accumulateSearchLoad(1_000_000, 400_000, now);

                SearchStats.Stats total = stats.stats().getTotal();
                List<SearchStats.WindowStats> windows = total.getWindows();
                assertThat(windows.get(0).recentSearchLoad(), greaterThan(0.0));
                assertThat(windows.get(0).recentSearchLoad(), closeTo(total.getSearchLoadRate(), 1e-12));
                assertThat(windows.get(0).recentSearchCpu(), closeTo(total.getSearchCpuRate(), 1e-12));
                assertThat(windows.get(1).recentSearchLoad(), equalTo(0.0));
                assertThat(windows.get(2).recentSearchLoad(), equalTo(0.0));
            }
        }
    }

    /**
     * Waiting isn't split: each window the waiting work reads waited all of the time. Work that doesn't know which segments it
     * reads waits on every window that holds segments.
     */
    public void testEachWindowWithWorkGetsAllTheWaiting() throws IOException {
        try (Directory dir = newDirectory()) {
            segments(dir, new int[][] { { 0, 30 }, { 2, 10 } });
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                ShardSearchStats all = withWindows(3, new AtomicInteger());
                ShardSearchStats some = withWindows(3, new AtomicInteger());
                long now = System.nanoTime();
                for (ShardSearchStats stats : List.of(all, some)) {
                    stats.observeReader(reader, true, now);
                }
                all.accumulateSearchWaiting(800_000, now);
                some.accumulateSearchWaiting(800_000, now, 1L << 2);

                SearchStats.Stats allTotal = all.stats().getTotal();
                assertThat(allTotal.getWindows().get(0).recentSearchWaiting(), closeTo(allTotal.getSearchWaitingRate(), 1e-12));
                assertThat(allTotal.getWindows().get(2).recentSearchWaiting(), closeTo(allTotal.getSearchWaitingRate(), 1e-12));
                assertThat(allTotal.getWindows().get(1).recentSearchWaiting(), equalTo(0.0));

                SearchStats.Stats someTotal = some.stats().getTotal();
                assertThat(someTotal.getWindows().get(2).recentSearchWaiting(), closeTo(someTotal.getSearchWaitingRate(), 1e-12));
                assertThat(someTotal.getWindows().get(0).recentSearchWaiting(), equalTo(0.0));
            }
        }
    }

    /**
     * On a shard across windows, what the search says it read from each window splits the load instead of the bytes.
     */
    public void testWhatASearchReadSplitsItsLoad() throws IOException {
        try (Directory dir = newDirectory()) {
            segments(dir, new int[][] { { 0, 30 }, { 2, 10 } });
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                ShardSearchStats stats = withWindows(3, new AtomicInteger());
                long now = System.nanoTime();
                stats.observeReader(reader, true, now);
                stats.accumulateSearchLoad(1_000_000, 0, now, new long[] { 0, 0, 5 });
                stats.accumulateSearchLoad(1_000_000, 0, now, new long[] { 0, 0, 0 });

                List<SearchStats.WindowStats> windows = stats.stats().getTotal().getWindows();
                // all of the first charge, and a quarter of the second, which read nothing and so follows the bytes
                double first = bytesOf(reader, 0) / (double) (bytesOf(reader, 0) + bytesOf(reader, 1));
                assertThat(windows.get(0).recentSearchLoad() / first, closeTo(windows.get(2).recentSearchLoad() / (2 - first), 1e-9));
            }
        }
    }

    /**
     * The bytes of each window are noted once for a reader, until they get old, since segments age.
     */
    public void testTheWindowsAreNotedOnceUntilTheyGetOld() throws IOException {
        try (Directory dir = newDirectory()) {
            segments(dir, new int[][] { { 0, 3 }, { 2, 1 } });
            AtomicInteger lookups = new AtomicInteger();
            ShardSearchStats stats = withWindows(3, lookups);
            long now = System.nanoTime();
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                stats.observeReader(reader, true, now);
                stats.observeReader(reader, true, now + ShardSearchStats.WINDOWS_MAX_AGE_NANOS - 1);
                assertThat(lookups.get(), equalTo(2));
                stats.observeReader(reader, true, now + ShardSearchStats.WINDOWS_MAX_AGE_NANOS);
                assertThat(lookups.get(), equalTo(4));
            }
            segments(dir, new int[][] { { 1, 2 } });
            try (DirectoryReader refreshed = DirectoryReader.open(dir)) {
                stats.observeReader(refreshed, true, now + ShardSearchStats.WINDOWS_MAX_AGE_NANOS);
                assertThat(lookups.get(), equalTo(7));
            }
        }
    }

    /**
     * A reader that is not the current one, like one a point in time keeps, is noted when nothing is noted yet or the bytes are
     * old, and does not replace those of another reader before that.
     */
    public void testAReaderThatIsNotCurrentIsNotedOnlyWhenNothingIs() throws IOException {
        try (Directory dir = newDirectory()) {
            segments(dir, new int[][] { { 0, 3 } });
            try (DirectoryReader first = DirectoryReader.open(dir)) {
                segments(dir, new int[][] { { 2, 3 } });
                try (DirectoryReader second = DirectoryReader.open(dir)) {
                    AtomicInteger lookups = new AtomicInteger();
                    ShardSearchStats stats = withWindows(3, lookups);
                    long now = System.nanoTime();
                    stats.observeReader(first, false, now);
                    assertThat(lookups.get(), equalTo(1));
                    stats.observeReader(second, false, now + 1);
                    assertThat(lookups.get(), equalTo(1));
                    stats.observeReader(second, true, now + 1);
                    assertThat(lookups.get(), equalTo(3));
                    stats.observeReader(first, false, now + ShardSearchStats.WINDOWS_MAX_AGE_NANOS + 1);
                    assertThat(lookups.get(), equalTo(4));
                }
            }
        }
    }

    /**
     * Each segment has the window its shard says, and a shard without windows has none.
     */
    public void testEachSegmentHasItsWindow() throws IOException {
        try (Directory dir = newDirectory()) {
            segments(dir, new int[][] { { 1, 3 }, { 2, 1 } });
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                ShardSearchStats stats = withWindows(3, new AtomicInteger());
                assertThat(stats.windowOf(reader.leaves().get(0)), equalTo(1));
                assertThat(stats.windowOf(reader.leaves().get(1)), equalTo(2));
                assertThat(stats.windowCount(), equalTo(3));
                ShardSearchStats withoutWindows = new ShardSearchStats(settings());
                assertThat(withoutWindows.windowOf(reader.leaves().get(0)), equalTo(-1));
                assertThat(withoutWindows.windowCount(), equalTo(0));
            }
        }
    }

    /**
     * A window target charges the totals and that window alone, whatever the bytes of the other windows.
     */
    public void testAWindowTargetChargesItsWindow() throws IOException {
        try (Directory dir = newDirectory()) {
            segments(dir, new int[][] { { 0, 30 }, { 2, 10 } });
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                ShardSearchStats stats = withWindows(3, new AtomicInteger());
                stats.observeReader(reader, true, System.nanoTime());
                stats.windowTarget(2).charge(1_000_000, 400_000, System.nanoTime());

                SearchStats.Stats total = stats.stats().getTotal();
                List<SearchStats.WindowStats> windows = total.getWindows();
                assertThat(windows.get(2).recentSearchLoad(), closeTo(total.getSearchLoadRate(), 1e-12));
                assertThat(windows.get(2).recentSearchCpu(), closeTo(total.getSearchCpuRate(), 1e-12));
                assertThat(windows.get(0), equalTo(new SearchStats.WindowStats("0", 0, 0, 0)));
            }
        }
    }

    /**
     * Load shared by several shards is split between them, then the share of each shard across windows between its windows by
     * what the search read from each.
     */
    public void testASharedLoadIsSplitByShardThenByWindow() throws IOException {
        try (Directory dir = newDirectory()) {
            segments(dir, new int[][] { { 0, 30 }, { 2, 10 } });
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                ShardSearchStats first = withWindows(3, new AtomicInteger());
                ShardSearchStats second = withWindows(3, new AtomicInteger());
                long now = System.nanoTime();
                first.observeReader(reader, true, now);
                second.observeReader(reader, true, now);
                ShardSearchStats.charge(List.of(first, second), new long[] { 3, 1 }, new long[][] { { 1, 0, 1 }, null }, 4_000_000, 0, now);

                List<SearchStats.WindowStats> firstWindows = first.stats().getTotal().getWindows();
                assertThat(firstWindows.get(0).recentSearchLoad(), closeTo(firstWindows.get(2).recentSearchLoad(), 1e-12));
                // the second read nothing it measured, so its share follows its bytes
                List<SearchStats.WindowStats> secondWindows = second.stats().getTotal().getWindows();
                assertThat(
                    secondWindows.get(0).recentSearchLoad(),
                    closeTo(secondWindows.get(2).recentSearchLoad() * bytesOf(reader, 0) / bytesOf(reader, 1), 1e-9)
                );
                assertThat(first.totalSearchLoadNanos(), equalTo(3_000_000L));
                assertThat(second.totalSearchLoadNanos(), equalTo(1_000_000L));
            }
        }
    }

    /**
     * Before a search read the shard, its windows aren't known, so its load goes to window 0.
     */
    public void testLoadBeforeAnySearchGoesToWindowZero() {
        ShardSearchStats stats = withWindows(3, new AtomicInteger());
        stats.accumulateSearchLoad(1_000_000, 0, System.nanoTime());
        SearchStats.Stats total = stats.stats().getTotal();
        List<SearchStats.WindowStats> windows = total.getWindows();
        assertThat(total.getSearchLoadRate(), greaterThan(0.0));
        assertThat(windows.get(0).recentSearchLoad(), closeTo(total.getSearchLoadRate(), 1e-12));
        assertThat(windows.get(1), equalTo(new SearchStats.WindowStats("1", 0, 0, 0)));
        assertThat(windows.get(2), equalTo(new SearchStats.WindowStats("2", 0, 0, 0)));
    }

    /**
     * The stats name each window by {@link SearchLoadWindows#name}.
     */
    public void testWindowsAreNamedByTheHook() {
        ShardSearchStats stats = new ShardSearchStats(settings());
        List<String> names = List.of("recent", "standard", "background");
        stats.setLoadWindows(new SearchLoadWindows() {
            @Override
            public int count() {
                return names.size();
            }

            @Override
            public String name(int window) {
                return names.get(window);
            }

            @Override
            public int windowOf(LeafReaderContext leaf) {
                return 0;
            }
        });
        assertThat(stats.stats().getTotal().getWindows().stream().map(SearchStats.WindowStats::name).toList(), equalTo(names));
    }

    /**
     * A shard of an index without windows reports the totals only.
     */
    public void testNoWindowsWithoutAMapping() throws IOException {
        try (Directory dir = newDirectory()) {
            segments(dir, new int[][] { { 0, 1 } });
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                ShardSearchStats stats = new ShardSearchStats(settings());
                stats.observeReader(reader, true);
                stats.accumulateSearchLoad(1_000_000, 0, System.nanoTime(), new long[] { 1 });
                SearchStats.Stats total = stats.stats().getTotal();
                assertThat(total.getWindows(), equalTo(List.of()));
                assertThat(total.getSearchLoadRate(), greaterThan(0.0));
            }
        }
    }

    private static long bytesOf(DirectoryReader reader, int leaf) throws IOException {
        return Lucene.segmentReader(reader.leaves().get(leaf).reader()).getSegmentInfo().sizeInBytes();
    }

    /**
     * Adds one segment per {@code {window, documents}}, whose documents name their window.
     */
    private static void segments(Directory dir, int[][] segments) throws IOException {
        try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
            for (int[] segment : segments) {
                for (int d = 0; d < segment[1]; d++) {
                    Document doc = new Document();
                    doc.add(new NumericDocValuesField(WINDOW_FIELD, segment[0]));
                    writer.addDocument(doc);
                }
                writer.commit();
            }
        }
    }

    /**
     * Windows that read the window of a segment from its first document, and count the lookups.
     */
    private static ShardSearchStats withWindows(int count, AtomicInteger lookups) {
        ShardSearchStats stats = new ShardSearchStats(settings());
        stats.setLoadWindows(new SearchLoadWindows() {
            @Override
            public int count() {
                return count;
            }

            @Override
            public int windowOf(LeafReaderContext leaf) {
                lookups.incrementAndGet();
                try {
                    NumericDocValues values = leaf.reader().getNumericDocValues(WINDOW_FIELD);
                    assertTrue(values.advanceExact(0));
                    return (int) values.longValue();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        });
        return stats;
    }

    private static SearchStatsSettings settings() {
        return new SearchStatsSettings(new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS));
    }
}
