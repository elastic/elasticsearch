/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.search.stats;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.index.search.stats.SearchStats.Stats;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class SearchStatsTests extends ESTestCase {

    // https://github.com/elastic/elasticsearch/issues/7644
    public void testShardLevelSearchGroupStats() throws Exception {
        // let's create two dummy search stats with groups
        Map<String, Stats> groupStats1 = new HashMap<>();
        Map<String, Stats> groupStats2 = new HashMap<>();
        groupStats2.put("group1", new Stats(1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1.0, 1.0, 1.0));
        SearchStats searchStats1 = new SearchStats(new Stats(1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1.0, 1.0, 1.0), 0, groupStats1);
        SearchStats searchStats2 = new SearchStats(new Stats(1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1.0, 1.0, 1.0), 0, groupStats2);

        // adding these two search stats and checking group stats are correct
        searchStats1.add(searchStats2);
        assertStats(groupStats1.get("group1"), 1);

        // another call, adding again ...
        searchStats1.add(searchStats2);
        assertStats(groupStats1.get("group1"), 2);

        // making sure stats2 was not affected (this would previously return 2!)
        assertStats(groupStats2.get("group1"), 1);

        // adding again would then return wrong search stats (would return 4! instead of 3)
        searchStats1.add(searchStats2);
        assertStats(groupStats1.get("group1"), 3);
    }

    private static void assertStats(Stats stats, long equalTo) {
        assertEquals(equalTo, stats.getQueryCount());
        assertEquals(equalTo, stats.getQueryTimeInMillis());
        assertEquals(equalTo, stats.getQueryCurrent());
        assertEquals(equalTo, stats.getFetchCount());
        assertEquals(equalTo, stats.getFetchTimeInMillis());
        assertEquals(equalTo, stats.getFetchCurrent());
        assertEquals(equalTo, stats.getScrollCount());
        assertEquals(equalTo, stats.getScrollTimeInMillis());
        assertEquals(equalTo, stats.getScrollCurrent());
        assertEquals(equalTo, stats.getSuggestCount());
        assertEquals(equalTo, stats.getSuggestTimeInMillis());
        assertEquals(equalTo, stats.getSuggestCurrent());
        assertEquals(equalTo, stats.getSearchLoadRate(), 0d);
        assertEquals(equalTo, stats.getSearchWaitingRate(), 0d);
        assertEquals(equalTo, stats.getSearchCpuRate(), 0d);
    }

    public void testSerialization() throws IOException {
        Stats stats = new Stats(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 1.5, 2.5, 0.5);
        NamedWriteableRegistry registry = new NamedWriteableRegistry(List.of());
        assertEquals(stats, copyWriteable(stats, registry, Stats::readStats));

        TransportVersion beforeCpu = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("search_query_cpu"));
        Stats withoutCpu = copyWriteable(stats, registry, Stats::readStats, beforeCpu);
        assertEquals(1.5, withoutCpu.getSearchLoadRate(), 0d);
        assertEquals(2.5, withoutCpu.getSearchWaitingRate(), 0d);
        assertEquals(0.0, withoutCpu.getSearchCpuRate(), 0d);

        TransportVersion beforeWaiting = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("search_query_waiting"));
        Stats old = copyWriteable(stats, registry, Stats::readStats, beforeWaiting);
        assertEquals(1.5, old.getSearchLoadRate(), 0d);
        assertEquals(0.0, old.getSearchWaitingRate(), 0d);
        assertEquals(0.0, old.getSearchCpuRate(), 0d);
    }

    public void testCoordinatorRatesSerialization() throws IOException {
        Stats stats = new Stats(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 1.5, 2.5, 0.5, 3.5, 4.5, 1.25, List.of());
        NamedWriteableRegistry registry = new NamedWriteableRegistry(List.of());
        assertEquals(stats, copyWriteable(stats, registry, Stats::readStats));

        TransportVersion beforeCoordinator = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("search_coordinator_load"));
        Stats old = copyWriteable(stats, registry, Stats::readStats, beforeCoordinator);
        assertEquals(0.5, old.getSearchCpuRate(), 0d);
        assertEquals(0.0, old.getCoordinatorLoadRate(), 0d);
        assertEquals(0.0, old.getCoordinatorWaitingRate(), 0d);
        assertEquals(0.0, old.getCoordinatorCpuRate(), 0d);
    }

    /**
     * The coordinator rates only exist for an index on the node that coordinates its queries, so other stats do not show them.
     */
    public void testCoordinatorRatesAreRenderedOnlyWhenSet() throws IOException {
        assertFalse(
            Strings.toString(new Stats(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 1.5, 2.5, 0.5, 0.0, 0.0, 0.0, List.of()))
                .contains("recent_coordinator")
        );

        String rendered = Strings.toString(Stats.coordinator(1.5, 2.5, 0.5));
        assertTrue(rendered.contains("\"recent_coordinator_load\":1.5"));
        assertTrue(rendered.contains("\"recent_coordinator_waiting\":2.5"));
        assertTrue(rendered.contains("\"recent_coordinator_cpu\":0.5"));
    }

    public void testAddSumsCoordinatorRates() {
        Stats total = Stats.coordinator(1.0, 2.0, 0.5);
        total.add(new Stats(1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1.0, 1.0, 1.0, 3.0, 1.0, 0.25, List.of()));
        assertEquals(4.0, total.getCoordinatorLoadRate(), 0d);
        assertEquals(3.0, total.getCoordinatorWaitingRate(), 0d);
        assertEquals(0.75, total.getCoordinatorCpuRate(), 0d);
        assertEquals(1.0, total.getSearchLoadRate(), 0d);
    }

    /**
     * The windows travel with the totals, with their names, and a node that predates them reads none.
     */
    public void testSerializationOfWindows() throws IOException {
        Stats stats = withWindows(
            new SearchStats.WindowStats("recent", 1.0, 0.5, 0.25),
            new SearchStats.WindowStats("old", 0.5, 0.0, 0.125)
        );
        NamedWriteableRegistry registry = new NamedWriteableRegistry(List.of());
        assertEquals(stats, copyWriteable(stats, registry, Stats::readStats));

        TransportVersion beforeWindows = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("search_load_windows"));
        Stats old = copyWriteable(stats, registry, Stats::readStats, beforeWindows);
        assertEquals(List.of(), old.getWindows());
        assertEquals(1.5, old.getSearchLoadRate(), 0d);
    }

    /**
     * Adding the stats of several shards adds their windows by name, and a shard without windows adds nothing to them.
     */
    public void testAddSumsWindowsByName() {
        Stats sum = withWindows(new SearchStats.WindowStats("recent", 1.0, 2.0, 0.5), new SearchStats.WindowStats("old", 3.0, 4.0, 1.0));
        sum.add(new Stats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1.0, 1.0, 1.0));
        // another shard lists its windows in another order, and has one the first doesn't
        sum.add(
            withWindows(
                new SearchStats.WindowStats("other", 0.25, 0.0, 0.0),
                new SearchStats.WindowStats("old", 1.0, 1.0, 0.5),
                new SearchStats.WindowStats("recent", 0.5, 0.5, 0.25)
            )
        );
        assertEquals(
            List.of(
                new SearchStats.WindowStats("recent", 1.5, 2.5, 0.75),
                new SearchStats.WindowStats("old", 4.0, 5.0, 1.5),
                new SearchStats.WindowStats("other", 0.25, 0.0, 0.0)
            ),
            sum.getWindows()
        );

        Stats noWindows = new Stats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0.0, 0.0, 0.0);
        noWindows.add(withWindows(new SearchStats.WindowStats("recent", 1.0, 0.0, 0.0)));
        assertEquals(List.of(new SearchStats.WindowStats("recent", 1.0, 0.0, 0.0)), noWindows.getWindows());

        Stats closing = new Stats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0.0, 0.0, 0.0);
        closing.addForClosingShard(withWindows(new SearchStats.WindowStats("recent", 1.0, 0.5, 0.25)));
        assertEquals(List.of(new SearchStats.WindowStats("recent", 1.0, 0.5, 0.25)), closing.getWindows());
    }

    /**
     * The windows show in the stats by name, and only for shards that split their load.
     */
    public void testWindowsShowByNameOnlyWhenSplit() {
        String withWindows = Strings.toString(
            new SearchStats(withWindows(new SearchStats.WindowStats("recent", 1.0, 0.5, 0.25)), 0, null),
            false,
            true
        );
        assertThat(
            withWindows,
            containsString(
                "\"recent_search_windows\":{\"recent\":"
                    + "{\"recent_search_load\":1.0,\"recent_search_waiting\":0.5,\"recent_search_cpu\":0.25}}"
            )
        );
        String without = Strings.toString(
            new SearchStats(new Stats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1.0, 1.0, 1.0), 0, null),
            false,
            true
        );
        assertThat(without, not(containsString("recent_search_windows")));
    }

    private static Stats withWindows(SearchStats.WindowStats... windows) {
        return new Stats(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 1.5, 2.5, 0.5, 0.0, 0.0, 0.0, List.of(windows));
    }
}
