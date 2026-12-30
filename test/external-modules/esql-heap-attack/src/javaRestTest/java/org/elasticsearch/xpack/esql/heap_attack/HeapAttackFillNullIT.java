/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.heap_attack;

import com.carrotsearch.randomizedtesting.annotations.TimeoutSuite;

import org.apache.http.HttpHost;
import org.apache.lucene.tests.util.TimeUnits;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * Checks that {@code FILLNULL <value> ON *} stays correct and releases every block when it expands into a thousand {@code COALESCE}s,
 * and that one wider than {@code esql.query.max_fillnull_fields} is rejected instead of slowing down quadratically.
 */
@TimeoutSuite(millis = 40 * TimeUnits.MINUTE)
public class HeapAttackFillNullIT extends HeapAttackFillNullTestCase {

    /**
     * Index: 1000 {@code long} columns, mapped but never written.
     * Query: {@code FILLNULL 0 ON *} over every row.
     * Expected: every column filled with 0; each all-null block takes {@code COALESCE}'s constant path.
     */
    public void testFillNullManyAllNullColumns() throws IOException {
        int fields = 1000;
        int docs = 100;
        initWideIndex(fields, docs, Shape.ALL_NULL);
        allowFillNullOnAll(fields);
        assertFilled(fields, docs, Shape.ALL_NULL);
    }

    /**
     * Index: 500 {@code long} columns, each null in half of the documents.
     * Query: {@code FILLNULL 0 ON *} over every row.
     * Expected: nulls become 0 and values are kept; each mixed block is rebuilt position by position.
     */
    public void testFillNullManyMixedNullColumns() throws IOException {
        int fields = 500;
        int docs = 100;
        initWideIndex(fields, docs, Shape.MIXED_NULL);
        allowFillNullOnAll(fields);
        assertFilled(fields, docs, Shape.MIXED_NULL);
    }

    /**
     * Index: 500 {@code long} columns, each null in half of the documents.
     * Query: eight {@code FILLNULL 0 ON *} released together from a start gate so they truly overlap.
     * Expected: each query either returns the fully filled result (checked value by value) or is shed with a 429, and no
     * node dies. The {@code COALESCE} block-array copies are not tracked by any breaker, so running wide fills in parallel
     * is where an out-of-memory would surface. Each query goes through a client pinned to one node, so a dropped request
     * cannot fail over and hide a node that died; every node is then probed again after the burst for an explicit
     * liveness check; and the {@code @After} {@link HeapAttackRestHelpers#assertRequestBreakerEmpty()} probe confirms the
     * breaker-accounted allocations return to zero - it cannot see the untracked array copies, which are transient
     * garbage rather than retained.
     */
    public void testFillNullConcurrentWideQueries() throws Exception {
        int fields = 500;
        int docs = 100;
        int clients = 8;
        initWideIndex(fields, docs, Shape.MIXED_NULL);
        allowFillNullOnAll(fields);

        List<RestClient> nodes = new ArrayList<>();
        try {
            for (HttpHost host : getClusterHosts()) {
                // One client per node, so a dropped coordinator connection cannot fail over and hide a dead node.
                // cleanupClientSettings() keeps the single-host pin while still routing to the active project on a
                // multi-project run (it is restClientSettings() otherwise), so the pinning does not drop that coverage.
                nodes.add(buildClient(cleanupClientSettings(), new HttpHost[] { host }));
            }
            ExecutorService pool = Executors.newFixedThreadPool(clients);
            AtomicBoolean abandoned = new AtomicBoolean();
            Throwable failure = null;
            int completed = 0;
            try {
                CountDownLatch go = new CountDownLatch(1);
                List<Future<Integer>> outcomes = new ArrayList<>(clients);
                boolean allSubmitted = false;
                try {
                    for (int c = 0; c < clients; c++) {
                        RestClient node = nodes.get(c % nodes.size());
                        outcomes.add(pool.submit(() -> {
                            go.await();
                            // A worker still at the gate when submission failed does not start its query.
                            return abandoned.get() ? 0 : runOneWideFillNull(node, fields, docs, Shape.MIXED_NULL);
                        }));
                    }
                    allSubmitted = true;
                } finally {
                    // Whatever stopped the submission, release the parked workers only to give up.
                    abandoned.set(allSubmitted == false);
                    go.countDown();
                }
                for (Future<Integer> outcome : outcomes) {
                    try {
                        if (outcome.get() > 0) {
                            completed++;
                        }
                    } catch (ExecutionException e) {
                        if (failure == null) {
                            failure = e.getCause();
                        }
                    }
                }
            } finally {
                // Let every started query finish; shutdownNow would leave their reservations held into teardown.
                pool.shutdown();
                assertTrue("the concurrent fills did not finish", pool.awaitTermination(10, TimeUnit.MINUTES));
            }
            if (failure != null) {
                throw new AssertionError("a concurrent fill failed", failure);
            }
            // At least one fill completes; the rest may be shed with a 429 under load.
            assertThat(completed, greaterThanOrEqualTo(1));
            // Explicit liveness the timeout backstop alone would not give: every node still coordinates a query.
            for (RestClient node : nodes) {
                assertNodeAnswers(node, docs);
            }
        } finally {
            IOUtils.close(nodes);
        }
    }

    /**
     * Runs one {@code FILLNULL 0 ON *} over the wide index through {@code node}, returning its column count
     * ({@code fields + 1}) when it completes, or {@code -1} when the coordinator sheds it with a 429 rather than running
     * out of memory - the safety property this exercises. A completed response is checked value by value, so a
     * regression that left nulls unfilled would fail rather than count as a success.
     */
    @SuppressWarnings("unchecked")
    private int runOneWideFillNull(RestClient node, int fields, int docs, Shape shape) throws IOException {
        try {
            Map<String, Object> response = responseAsMap(query(node, wideQuery(true, docs, false), "columns,values"));
            assertFilledResponse(response, fields, docs, shape);
            return ((List<Map<String, Object>>) response.get("columns")).size();
        } catch (ResponseException e) {
            assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(429));
            return -1;
        }
    }

    /** A cheap probe that {@code node} still coordinates a query after the concurrent burst. */
    @SuppressWarnings("unchecked")
    private void assertNodeAnswers(RestClient node, int docs) throws IOException {
        String count = startQuery().append("FROM ").append(INDEX).append(" | STATS c = COUNT(*)").append('"').append('}').toString();
        Map<String, Object> response = responseAsMap(query(node, count, "values"));
        List<List<Object>> values = (List<List<Object>>) response.get("values");
        assertThat(values, hasSize(1));
        assertThat(((Number) values.get(0).get(0)).longValue(), equalTo((long) docs));
    }

    @SuppressWarnings("unchecked")
    public void testFillNullAtDefaultFieldLimit() throws IOException {
        int limit = EsqlFlags.ESQL_MAX_FILLNULL_FIELDS.getDefault(Settings.EMPTY);
        int docs = 100;
        initWideIndex(limit, docs, Shape.ALL_NULL);

        ResponseException e = expectThrows(ResponseException.class, () -> query(wideQuery(true, docs, false), "error"));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        Map<String, Object> error = (Map<String, Object>) responseAsMap(e.getResponse()).get("error");
        assertThat(error.get("type"), equalTo("verification_exception"));
        assertThat(
            (String) error.get("reason"),
            allOf(
                containsString("FILLNULL would fill " + (limit + 1) + " columns"),
                containsString("exceeding the limit of " + limit + " set by the [esql.query.max_fillnull_fields] cluster setting")
            )
        );

        String fillAllButSortKey = sortedFillNullQuery("f*", fieldName(0), docs, false);
        Map<String, Object> response = responseAsMap(query(fillAllButSortKey, "columns,values"));
        List<Map<String, Object>> columns = (List<Map<String, Object>>) response.get("columns");
        assertThat(columns, hasSize(limit + 1));
        List<List<Object>> values = (List<List<Object>>) response.get("values");
        assertThat(values, hasSize(docs));
        for (List<Object> row : values) {
            for (int c = 0; c < columns.size(); c++) {
                if ("sort_key".equals(columns.get(c).get("name")) == false) {
                    assertThat(((Number) row.get(c)).longValue(), equalTo(0L));
                }
            }
        }
    }

    /**
     * Index: four indices of 300 disjoint {@code long} columns each, so {@code FROM fillnull_pattern-*} unions a
     * 1,200-column mapping - wider than the default {@code index.mapping.total_fields.limit} - across an index pattern
     * that covers many indices. Each index populates one of its own fields with a nonzero id; every other column, including
     * the fields that belong to the other indices, is null.
     * Query: {@code FILLNULL 0 ON *} over the pattern.
     * Expected: at the default cap the query is rejected counting the merged column total; once the cap is raised past it,
     * {@code ON *} fills the whole union - preserving each index's populated value on its own rows and writing {@code 0}
     * for the columns that were genuinely null (the other indices' fields on those rows, and this index's field on theirs).
     */
    @SuppressWarnings("unchecked")
    public void testFillNullAcrossWideIndexPattern() throws IOException {
        int indices = 4;
        int fieldsPerIndex = 300;
        int docsPerIndex = 20;
        int merged = indices * fieldsPerIndex;
        initWidePattern("fillnull_pattern", indices, fieldsPerIndex, docsPerIndex);

        // At the default cap the pattern is rejected, counting every index's columns toward the merged total plus sort_key.
        int defaultCap = EsqlFlags.ESQL_MAX_FILLNULL_FIELDS.getDefault(Settings.EMPTY);
        ResponseException e = expectThrows(ResponseException.class, () -> query(patternFillNullQuery("fillnull_pattern-*"), "error"));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        Map<String, Object> error = (Map<String, Object>) responseAsMap(e.getResponse()).get("error");
        assertThat(error.get("type"), equalTo("verification_exception"));
        assertThat(
            (String) error.get("reason"),
            allOf(
                containsString("FILLNULL would fill " + (merged + 1) + " columns"),
                containsString("exceeding the limit of " + defaultCap + " set by the [esql.query.max_fillnull_fields] cluster setting")
            )
        );

        // Raising the cap over the merged total lets ON * fill the whole union across the four indices.
        allowFillNullOnAll(merged);
        Map<String, Object> response = responseAsMap(query(patternFillNullQuery("fillnull_pattern-*"), "columns,values"));
        assertPatternFilled(response, indices, fieldsPerIndex, docsPerIndex);
    }

    private static String patternFillNullQuery(String pattern) {
        return startQuery().append("FROM ").append(pattern).append("\n| FILLNULL 0 ON *\n| LIMIT 10000").append('"').append('}').toString();
    }

    /**
     * Asserts a {@code FILLNULL 0 ON *} response over a {@link #initWidePattern} union: {@code indices * fieldsPerIndex + 1}
     * long columns, {@code indices * docsPerIndex} rows, and in each row the owning index's populated field still carries
     * its nonzero id (preserved, not overwritten) while every other column - the other indices' fields, missing on this
     * row - is {@code 0} (filled). This separates a genuine fill from a column that was simply never populated.
     */
    @SuppressWarnings("unchecked")
    private static void assertPatternFilled(Map<String, Object> response, int indices, int fieldsPerIndex, int docsPerIndex) {
        int merged = indices * fieldsPerIndex;
        List<Map<String, Object>> columns = (List<Map<String, Object>>) response.get("columns");
        assertThat(columns, hasSize(merged + 1));
        int sortKey = -1;
        Map<Integer, Integer> fieldToColumn = new HashMap<>();
        for (int c = 0; c < columns.size(); c++) {
            assertThat(columns.get(c).get("type"), equalTo("long"));
            String name = (String) columns.get(c).get("name");
            if ("sort_key".equals(name)) {
                assertThat("duplicate sort_key column", sortKey, equalTo(-1));
                sortKey = c;
            } else {
                // put returns the previous mapping, so a repeated label (and thus a silently omitted one) fails here.
                assertThat("duplicate column " + name, fieldToColumn.put(Integer.parseInt(name.substring(1)), c), nullValue());
            }
        }
        assertThat("no sort_key column", sortKey, greaterThanOrEqualTo(0));
        // Every field of the union appears exactly once: none omitted, none repeated.
        for (int field = 0; field < merged; field++) {
            assertThat("missing column " + fieldName(field), fieldToColumn.containsKey(field), equalTo(true));
        }
        assertThat(fieldToColumn.size(), equalTo(merged));

        int rows = indices * docsPerIndex;
        List<List<Object>> values = (List<List<Object>>) response.get("values");
        assertThat(values, hasSize(rows));
        Set<Long> seenIds = new HashSet<>();
        for (List<Object> row : values) {
            long id = ((Number) row.get(sortKey)).longValue();
            // Ids run 1..rows, one per document: this rejects an all-zero response (id 0) and duplicated rows that
            // would otherwise hide a missing row from another index behind the bare row count.
            assertThat("sort_key out of range: " + id, id, allOf(greaterThanOrEqualTo(1L), lessThanOrEqualTo((long) rows)));
            assertThat("duplicate sort_key " + id, seenIds.add(id), equalTo(true));
            int ownedField = patternOwnedField((int) ((id - 1) / docsPerIndex), fieldsPerIndex);
            for (Map.Entry<Integer, Integer> entry : fieldToColumn.entrySet()) {
                int field = entry.getKey();
                long expected = field == ownedField ? id : 0;
                String description = "row " + id + " column " + fieldName(field);
                assertThat(description, row.get(entry.getValue()), instanceOf(Number.class));
                assertThat(description, ((Number) row.get(entry.getValue())).longValue(), equalTo(expected));
            }
        }
        assertThat(seenIds, hasSize(rows));
    }

    private void assertFilled(int fields, int docs, Shape shape) throws IOException {
        assertFilledResponse(responseAsMap(query(wideQuery(true, docs, false), "columns,values")), fields, docs, shape);
    }

    /**
     * Asserts a {@code FILLNULL 0 ON *} response over the wide index filled every column: {@code fields + 1} long columns
     * including {@code sort_key}, {@code docs} rows, and each cell either the document's value (a populated
     * {@link Shape#MIXED_NULL} cell) or {@code 0} (a null that was filled).
     */
    @SuppressWarnings("unchecked")
    private static void assertFilledResponse(Map<String, Object> response, int fields, int docs, Shape shape) {
        List<Map<String, Object>> columns = (List<Map<String, Object>>) response.get("columns");
        assertThat(columns, hasSize(fields + 1));
        int sortKey = -1;
        for (int c = 0; c < columns.size(); c++) {
            assertThat(columns.get(c).get("type"), equalTo("long"));
            if ("sort_key".equals(columns.get(c).get("name"))) {
                sortKey = c;
            }
        }
        assertThat("no sort_key column", sortKey, greaterThanOrEqualTo(0));

        List<List<Object>> values = (List<List<Object>>) response.get("values");
        assertThat(values, hasSize(docs));
        for (List<Object> row : values) {
            long doc = ((Number) row.get(sortKey)).longValue();
            for (int c = 0; c < columns.size(); c++) {
                if (c == sortKey) {
                    continue;
                }
                int field = Integer.parseInt(((String) columns.get(c).get("name")).substring(1));
                long expected = shape == Shape.MIXED_NULL && isPopulated(field, (int) doc) ? doc : 0;
                String description = "doc " + doc + " column " + fieldName(field);
                assertThat(description, row.get(c), instanceOf(Number.class));
                assertThat(description, ((Number) row.get(c)).longValue(), equalTo(expected));
            }
        }
    }
}
