/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;

/**
 * {@code FORK} branches that start with the same plan run it once and share its rows, see
 * {@link org.elasticsearch.xpack.esql.plugin.QueryPragmas#FORK_SHARE_PREFIX}. The results must be the ones of the branches that each
 * read the source, and the source must be read once.
 */
public class ForkSharedPrefixIT extends AbstractEsqlIntegTestCase {

    private static final int SESSIONS = 40;
    private static final int EVENTS = 1_200;

    @Before
    public void requirePragmasAndIndex() {
        assumeTrue("requires query pragmas", canUseQueryPragmas());
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("events")
                .setSettings(Settings.builder().put("index.number_of_shards", 3).put("index.number_of_replicas", 0))
                .setMapping(
                    "ts",
                    "type=date",
                    "session",
                    "type=keyword",
                    "browser",
                    "type=keyword",
                    "country",
                    "type=keyword",
                    "duration",
                    "type=long"
                )
        );
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        String[] browsers = { "chrome", "safari", "firefox", "edge" };
        String[] countries = { "us", "de", "fr", "jp", "br" };
        for (int i = 0; i < EVENTS; i++) {
            int session = i % SESSIONS;
            bulk.add(
                client().prepareIndex("events")
                    .setSource(
                        "ts",
                        1_700_000_000_000L + i * 1000L,
                        "session",
                        "s" + session,
                        "browser",
                        browsers[session % browsers.length],
                        "country",
                        countries[(session * 7) % countries.length],
                        "duration",
                        (i * 37L) % 900
                    )
            );
        }
        assertFalse(bulk.get().hasFailures());
    }

    private record Outcome(List<String> rows, long documentsFound) {}

    private Outcome run(String query, QueryPragmas.ForkSharePrefix share, int branchParallelDegree) {
        var pragmas = new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.FORK_SHARE_PREFIX.getKey(), share.name().toLowerCase(Locale.ROOT))
                .put(QueryPragmas.BRANCH_PARALLEL_DEGREE.getKey(), branchParallelDegree)
                .build()
        );
        try (var resp = run(syncEsqlQueryRequest(query).pragmas(pragmas))) {
            List<String> rows = new ArrayList<>();
            getValuesList(resp).forEach(row -> rows.add(row.toString()));
            return new Outcome(rows.stream().sorted().collect(Collectors.toList()), resp.documentsFound());
        }
    }

    /**
     * What the issue is about: a list, KPIs and facets over the sessions of one aggregation, one branch for each. The prefix is the
     * aggregation, so it is bounded, and each branch reads its rows instead of the source.
     */
    public void testBoundedPrefixIsReadOnce() {
        String query = """
            FROM events
            | STATS first_ts = MIN(ts), n = COUNT(*), browser = MAX(browser), country = MAX(country), slow = MAX(duration) BY session
            | FORK (SORT first_ts DESC, session | LIMIT 7)
                   (STATS sessions = COUNT(*), events = SUM(n), slowest = MAX(slow))
                   (STATS sessions = COUNT(*), events = SUM(n) BY browser)
                   (STATS sessions = COUNT(*) BY country)
            """;
        Outcome off = run(query, QueryPragmas.ForkSharePrefix.OFF, 2);
        for (int degree : new int[] { 1, 2, 8 }) {
            Outcome shared = run(query, QueryPragmas.ForkSharePrefix.BOUNDED, degree);
            assertThat("branch_parallel_degree=" + degree, shared.rows, equalTo(off.rows));
            assertThat(
                "the source is read once, not once for each of the four branches",
                shared.documentsFound,
                lessThan(off.documentsFound)
            );
            assertThat(shared.documentsFound, equalTo(off.documentsFound / 4));
        }
    }

    /**
     * A prefix that only filters has every row of the source, and each branch can push its own filter and aggregation down to the
     * shards: it is not shared, and reads as it does without the pragma.
     */
    public void testPrefixThatOnlyFiltersIsNotShared() {
        String query = """
            FROM events
            | WHERE duration >= 100
            | EVAL slow = duration > 500
            | FORK (STATS n = COUNT(*) BY browser)
                   (STATS n = COUNT(*), total = SUM(duration) BY country)
                   (STATS n = COUNT(*) BY slow)
            """;
        Outcome off = run(query, QueryPragmas.ForkSharePrefix.OFF, 2);
        Outcome bounded = run(query, QueryPragmas.ForkSharePrefix.BOUNDED, 2);
        assertThat(bounded.rows, equalTo(off.rows));
        assertThat("not shared: no pipeline breaker in the prefix", bounded.documentsFound, equalTo(off.documentsFound));
    }

    /**
     * Branches that differ at the source have nothing to share: each keeps its own filter on the scan.
     */
    public void testBranchesWithDifferentFiltersShareNothing() {
        String query = """
            FROM events
            | FORK (WHERE browser == "chrome" | STATS n = COUNT(*) BY country)
                   (WHERE browser == "safari" | STATS n = COUNT(*) BY country)
            """;
        Outcome off = run(query, QueryPragmas.ForkSharePrefix.OFF, 2);
        Outcome always = run(query, QueryPragmas.ForkSharePrefix.BOUNDED, 2);
        assertThat(always.rows, equalTo(off.rows));
        assertThat(always.documentsFound, equalTo(off.documentsFound));
    }

    /**
     * A command after the {@code FORK} sees the rows of all the branches, as it does when each branch reads on its own.
     */
    public void testCommandsAfterTheFork() {
        String query = """
            FROM events
            | STATS n = COUNT(*), total = SUM(duration) BY session, browser
            | FORK (WHERE n > 0 | STATS sessions = COUNT(*), events = SUM(n) BY browser)
                   (STATS sessions = COUNT(*), events = SUM(n), total = SUM(total))
            | SORT _fork, browser
            | LIMIT 100
            """;
        Outcome off = run(query, QueryPragmas.ForkSharePrefix.OFF, 2);
        Outcome shared = run(query, QueryPragmas.ForkSharePrefix.BOUNDED, 2);
        assertThat(shared.rows, equalTo(off.rows));
        assertThat(shared.documentsFound, lessThan(off.documentsFound));
    }

    /**
     * A branch that stops early, because it has its {@code LIMIT}, must not stop the others from getting every row.
     */
    public void testBranchThatStopsEarly() {
        String query = """
            FROM events
            | STATS n = COUNT(*), first_ts = MIN(ts) BY session
            | FORK (SORT first_ts | LIMIT 1)
                   (STATS sessions = COUNT(*), events = SUM(n))
            """;
        Outcome off = run(query, QueryPragmas.ForkSharePrefix.OFF, 2);
        Outcome shared = run(query, QueryPragmas.ForkSharePrefix.BOUNDED, 2);
        assertThat(shared.rows, equalTo(off.rows));
    }

    /**
     * A limit in the prefix bounds it too, and a branch can still count its rows only.
     */
    public void testPrefixWithLimitAndRowCountOnly() {
        String query = """
            FROM events
            | SORT ts DESC, session
            | LIMIT 100
            | FORK (STATS n = COUNT(*) BY browser)
                   (STATS total = COUNT(*))
                   (STATS s = SUM(duration) BY country)
            """;
        Outcome off = run(query, QueryPragmas.ForkSharePrefix.OFF, 2);
        Outcome shared = run(query, QueryPragmas.ForkSharePrefix.BOUNDED, 2);
        assertThat(shared.rows, equalTo(off.rows));
    }

    /**
     * Two uses of the rows in one branch (a self-reading command above the prefix) and a branch that reads no column of them.
     */
    public void testBranchesThatReadDifferentColumns() {
        String query = """
            FROM events
            | STATS n = COUNT(*), total = SUM(duration), browser = MAX(browser) BY session
            | FORK (KEEP session, n | SORT n DESC, session | LIMIT 3)
                   (STATS rows = COUNT(*))
                   (EVAL big = total > 10000 | STATS big_sessions = COUNT(*) BY big, browser)
            """;
        Outcome off = run(query, QueryPragmas.ForkSharePrefix.OFF, 2);
        Outcome shared = run(query, QueryPragmas.ForkSharePrefix.BOUNDED, 2);
        assertThat(shared.rows, equalTo(off.rows));
        assertThat(shared.documentsFound, lessThan(off.documentsFound));
    }

    /**
     * When another branch does not share the prefix, the matching subset still shares one scan while the unrelated branch runs on its own.
     */
    public void testSubsetPrefixSharing() {
        String query = """
            FROM events
            | FORK (STATS n = COUNT(*), slow = MAX(duration) BY session | SORT slow DESC, session | LIMIT 5)
                   (STATS n = COUNT(*), slow = MAX(duration) BY session | STATS sessions = COUNT(*), events = SUM(n))
                   (STATS n = COUNT(*), slow = MAX(duration) BY session | STATS avg_slow = AVG(slow))
                   (WHERE duration > 500 | STATS raw_slow = COUNT(*) BY country)
            """;
        Outcome off = run(query, QueryPragmas.ForkSharePrefix.OFF, 2);
        Outcome shared = run(query, QueryPragmas.ForkSharePrefix.BOUNDED, 2);
        assertThat(shared.rows, equalTo(off.rows));
        assertThat(shared.documentsFound, lessThan(off.documentsFound));
    }

    /**
     * When every branch shares the same filter directly above the prefix after optimization, pushing it into the prefix preserves results.
     */
    public void testCommonBranchFilterPushdown() {
        String query = """
            FROM events
            | STATS n = COUNT(*), browser = MAX(browser), country = MAX(country), slow = MAX(duration) BY session
            | FORK (EVAL b = browser | WHERE b == "chrome" | STATS sessions = COUNT(*), events = SUM(n) BY country)
                   (WHERE browser == "chrome" | STATS max_slow = MAX(slow))
                   (WHERE browser == "chrome" AND 1 == 1 | STATS avg_slow = AVG(slow))
            """;
        Outcome off = run(query, QueryPragmas.ForkSharePrefix.OFF, 2);
        Outcome shared = run(query, QueryPragmas.ForkSharePrefix.BOUNDED, 2);
        assertThat(shared.rows, equalTo(off.rows));
        assertThat(shared.documentsFound, equalTo(off.documentsFound / 3));
    }

    /**
     * A shared prefix inside a query that also opens a {@code QuerySnapshot} (e.g. a {@code FORK} with a shared prefix alongside
     * another index read in a {@code FORK} or {@code UNION}) must have its relation visible to snapshot planning so its shards
     * are never silently skipped.
     */
    public void testSharedPrefixVisibleToQuerySnapshot() {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("other_events")
                .setSettings(Settings.builder().put("index.number_of_shards", 2).put("index.number_of_replicas", 0))
                .setMapping("browser", "type=keyword", "n", "type=long")
        );
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        bulk.add(client().prepareIndex("other_events").setSource("browser", "opera", "n", 7L));
        assertFalse(bulk.get().hasFailures());

        // The outer FORK reads other_events in both branches (triggering QuerySnapshots.needed == true), while the inner FORK
        // (kept unflattened by LIMIT 100) shares its prefix over events. Without WithSharedPrefix exposing events to
        // PlannerUtils.snapshotRelations, the snapshot would cover only other_events and silently skip all shards of events.
        String query = """
            FROM (FROM other_events | FORK (STATS c = COUNT(*) BY browser) (STATS c = SUM(n) BY browser) | LIMIT 100),
                 (FROM events | STATS n = COUNT(*), browser = MAX(browser) BY session
                  | FORK (STATS c = COUNT(*) BY browser) (STATS c = SUM(n) BY browser) | LIMIT 100)
            | KEEP browser, c
            """;
        Outcome off = run(query, QueryPragmas.ForkSharePrefix.OFF, 2);
        Outcome shared = run(query, QueryPragmas.ForkSharePrefix.BOUNDED, 2);
        assertThat(shared.rows, equalTo(off.rows));
        assertThat(shared.documentsFound, lessThan(off.documentsFound));
    }
}
