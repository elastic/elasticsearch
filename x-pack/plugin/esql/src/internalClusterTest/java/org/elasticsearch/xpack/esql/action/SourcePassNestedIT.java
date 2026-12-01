/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.startsWith;

/**
 * A {@code NESTED_ANY} must keep the same parents whether the plan evaluates it after the source, or, with the {@code source_pass}
 * pragma, the source reads the children of each parent in the same pass as the parents. The conjuncts here are ones Lucene cannot
 * run whole, because a whole predicate Lucene runs never reaches the source's pass. The index has parents with no children, children
 * with missing and multivalued fields, a second level of nested objects, several shards and segments, and deleted and updated parents.
 */
public class SourcePassNestedIT extends AbstractEsqlIntegTestCase {
    private static final String INDEX = "nested_pass";
    private static final int PARENTS = 300;

    private static final String ITEMS_MAPPING = """
        {
          "properties": {
            "id": { "type": "integer" },
            "cat": { "type": "keyword" },
            "items": {
              "type": "nested",
              "%s": %s,
              "properties": {
                "sku": { "type": "keyword" },
                "qty": { "type": "integer" },
                "price": { "type": "double" },
                "mv": { "type": "integer" },
                "sub": { "type": "nested", "properties": { "x": { "type": "integer" } } }
              }
            }
          }
        }
        """;

    @BeforeClass
    public static void requireSnapshotBuild() {
        assumeTrue("the source_pass pragma is snapshot-only", Build.current().isSnapshot());
    }

    @Before
    public void populate() {
        create(INDEX, "include_in_parent", false, between(1, 3));
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < PARENTS; i++) {
            bulk.add(client().prepareIndex(INDEX).setId(Integer.toString(i)).setSource(parent(i, randomInt(5))));
            if (i % 100 == 99) {
                assertFalse(bulk.get().hasFailures());
                client().admin().indices().prepareFlush(INDEX).get();
                bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            }
        }
        assertThat(bulk.numberOfActions(), equalTo(0));
    }

    private void create(String index, String includeSetting, boolean include, int shards) {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(index)
                .setSettings(Settings.builder().put("index.number_of_shards", shards))
                .setMapping(String.format(java.util.Locale.ROOT, ITEMS_MAPPING, includeSetting, include))
        );
    }

    private static Map<String, Object> parent(int id, int items) {
        Map<String, Object> doc = new HashMap<>();
        doc.put("id", id);
        if (randomInt(4) != 0) {
            doc.put("cat", randomFrom("x", "y"));
        }
        if (items > 0 || randomBoolean()) {
            List<Map<String, Object>> children = new ArrayList<>();
            for (int c = 0; c < items; c++) {
                children.add(child());
            }
            doc.put("items", children);
        }
        return doc;
    }

    private static Map<String, Object> child() {
        Map<String, Object> child = new HashMap<>();
        if (randomInt(9) != 0) {
            child.put("sku", randomFrom("a", "b", "c"));
        }
        if (randomInt(9) != 0) {
            child.put("qty", randomIntBetween(1, 10));
        }
        if (randomInt(9) != 0) {
            child.put("price", randomIntBetween(1, 10));
        }
        if (randomInt(5) == 0) {
            child.put("mv", List.of(randomIntBetween(0, 10), randomIntBetween(0, 10)));
        } else if (randomInt(5) != 0) {
            child.put("mv", randomIntBetween(0, 10));
        }
        int subs = randomInt(2);
        if (subs > 0) {
            List<Map<String, Object>> list = new ArrayList<>();
            for (int s = 0; s < subs; s++) {
                list.add(Map.of("x", randomIntBetween(1, 10)));
            }
            child.put("sub", list);
        }
        return child;
    }

    public void testAConjunctLuceneCannotRun() {
        sameRows("WHERE NESTED_ANY(items.qty > items.price)");
    }

    public void testANativeConjunctAndAnEvaluatedOneHoldOnTheSameChild() {
        sameRows("WHERE NESTED_ANY(items.sku == \"a\" AND items.qty > items.price)");
    }

    public void testANegatedPredicate() {
        sameRows("WHERE NOT NESTED_ANY(items.qty > items.price)");
    }

    public void testANegatedPredicateWithANativeConjunct() {
        sameRows("WHERE NOT NESTED_ANY(items.sku == \"a\" AND items.qty > items.price)");
    }

    public void testAPredicateBesideAParentConjunctLuceneRuns() {
        sameRows("WHERE cat == \"x\" AND NESTED_ANY(items.qty > items.price)");
    }

    public void testAPredicateBesideAParentConjunctTheSourceEvaluates() {
        sameRows("WHERE id * 2 > 50 AND NESTED_ANY(items.qty > items.price)");
    }

    public void testTwoPredicatesOnDifferentFields() {
        sameRows("WHERE NESTED_ANY(items.qty > items.price) AND NESTED_ANY(items.price > items.mv)");
    }

    public void testAPredicateOnAMultivaluedChildField() {
        sameRows("WHERE NESTED_ANY(items.mv > items.qty)");
    }

    public void testAPredicateOnAMissingChildField() {
        sameRows("WHERE NESTED_ANY(items.price + items.qty > 12 AND items.price < 11)");
    }

    public void testTheColumnsOfTheParentAreStillEmitted() {
        sameRowsIn(INDEX, "WHERE NESTED_ANY(items.qty > items.price) | KEEP id, cat | SORT id | LIMIT 1000");
    }

    public void testAGroupedCountOverAPredicate() {
        sameRowsIn(INDEX, "WHERE NESTED_ANY(items.qty > items.price) | STATS c = COUNT(*) BY cat | SORT cat");
    }

    public void testNoParentMatches() {
        sameRows("WHERE NESTED_ANY(items.qty > items.price + 1000)");
    }

    public void testEveryParentWithAChildMatches() {
        sameRows("WHERE NESTED_ANY(items.qty >= items.price OR items.qty IS NULL)");
    }

    public void testADeletedParentIsNotReturnedAndDoesNotLendItsChildren() {
        for (int i = 0; i < PARENTS; i += between(2, 6)) {
            client().prepareDelete(INDEX, Integer.toString(i)).get();
        }
        client().admin().indices().prepareRefresh(INDEX).get();
        sameRows("WHERE NESTED_ANY(items.qty > items.price)");
        sameRows("WHERE NOT NESTED_ANY(items.qty > items.price)");
    }

    public void testAnUpdatedParentIsReadWithItsNewChildren() {
        for (int i = 0; i < PARENTS; i += between(2, 6)) {
            client().prepareIndex(INDEX).setId(Integer.toString(i)).setSource(parent(i, randomInt(3))).get();
        }
        client().admin().indices().prepareRefresh(INDEX).get();
        sameRows("WHERE NESTED_ANY(items.qty > items.price)");
        sameRows("WHERE NOT NESTED_ANY(items.qty > items.price)");
    }

    public void testChildrenCopiedToTheParentAreNotCountedTwice() {
        String copied = "nested_copied";
        create(copied, "include_in_parent", true, between(1, 2));
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < 100; i++) {
            bulk.add(client().prepareIndex(copied).setSource(parent(i, randomInt(4))));
        }
        assertFalse(bulk.get().hasFailures());
        sameRowsIn(copied, "WHERE NESTED_ANY(items.qty > items.price) | KEEP id | SORT id | LIMIT 1000");
        sameRowsIn(copied, "WHERE NOT NESTED_ANY(items.qty > items.price) | KEEP id | SORT id | LIMIT 1000");
    }

    public void testAParentWithMoreChildrenThanTheSourceReadsAtOnce() {
        String big = "nested_big";
        create(big, "include_in_root", false, 1);
        int children = 3000;
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        // the matching child comes first, last, in the middle, and never
        int[] matching = { 0, children - 1, children / 2, -1 };
        for (int p = 0; p < matching.length; p++) {
            List<Map<String, Object>> items = new ArrayList<>();
            for (int c = 0; c < children; c++) {
                items.add(Map.of("sku", "a", "qty", c == matching[p] ? 9 : 1, "price", 5));
            }
            bulk.add(client().prepareIndex(big).setSource(Map.of("id", p, "items", items)));
        }
        assertFalse(bulk.get().hasFailures());
        sameRowsIn(big, "WHERE NESTED_ANY(items.qty > items.price) | KEEP id | SORT id | LIMIT 10");
        sameRowsIn(big, "WHERE NOT NESTED_ANY(items.qty > items.price) | KEEP id | SORT id | LIMIT 10");
        assertThat(
            rows("FROM " + big + " | WHERE NESTED_ANY(items.qty > items.price) | KEEP id | SORT id", true),
            equalTo(List.of(List.of(0), List.of(1), List.of(2)))
        );
    }

    public void testAnIndexThatDoesNotMapTheNestedPathHasParentsWithoutChildren() {
        String plain = "plain_pass";
        assertAcked(client().admin().indices().prepareCreate(plain).setMapping("id", "type=integer", "cat", "type=keyword"));
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < 50; i++) {
            bulk.add(client().prepareIndex(plain).setSource("id", PARENTS + i, "cat", "x"));
        }
        assertFalse(bulk.get().hasFailures());
        String both = INDEX + "," + plain;
        sameRowsIn(both, "WHERE NESTED_ANY(items.qty > items.price) | KEEP id | SORT id | LIMIT 1000");
        sameRowsIn(both, "WHERE NOT NESTED_ANY(items.qty > items.price) | KEEP id | SORT id | LIMIT 1000");
    }

    public void testAFilterOfAnAliasStillNarrowsThePredicate() {
        assertAcked(
            client().admin()
                .indices()
                .prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .addAlias(INDEX, "only_x", QueryBuilders.termQuery("cat", "x"))
        );
        sameRowsIn("only_x", "WHERE NESTED_ANY(items.qty > items.price) | KEEP id | SORT id | LIMIT 1000");
    }

    public void testTheRequestFilterStillNarrowsThePredicate() {
        String query = "FROM " + INDEX + " | WHERE NESTED_ANY(items.qty > items.price) | KEEP id | SORT id | LIMIT 1000";
        List<List<Object>> expected = rowsWithFilter(query, false);
        assertThat(rowsWithFilter(query, true), equalTo(expected));
        assertThat(expected.size() < rows(query, false).size(), equalTo(true));
    }

    public void testALimitStopsTheSourceEarly() {
        String count = "FROM " + INDEX + " | WHERE NESTED_ANY(items.qty > items.price) | STATS c = COUNT(*)";
        long matching = (long) rows(count, false).get(0).get(0);
        String query = "FROM " + INDEX + " | WHERE NESTED_ANY(items.qty > items.price) | LIMIT 7 | STATS c = COUNT(*)";
        List<List<Object>> expected = List.of(List.of(Math.min(7L, matching)));
        assertThat(rows(query, false), equalTo(expected));
        assertThat(rows(query, true), equalTo(expected));
    }

    public void testTheSourceReadsTheChildrenInItsPass() {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(
            "FROM " + INDEX + " | WHERE NESTED_ANY(items.qty > items.price) | KEEP id"
        );
        request.profile(true);
        request.pragmas(pragmas(true));
        Set<String> queries = new TreeSet<>();
        List<String> operators = new ArrayList<>();
        try (EsqlQueryResponse response = run(request)) {
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    operators.add(operator.operator());
                    if (operator.status() instanceof LuceneSourceOperator.Status status) {
                        queries.addAll(status.processedQueries());
                    }
                }
            }
        }
        assertThat(queries.size(), greaterThan(0));
        assertThat(queries, hasItem(startsWith("SourcePass[")));
        assertTrue(operators.stream().noneMatch(operator -> operator.startsWith("FilterOperator")));
    }

    private void sameRows(String where) {
        sameRowsIn(INDEX, where + " | KEEP id | SORT id | LIMIT 1000");
    }

    private void sameRowsIn(String source, String pipeline) {
        String query = "FROM " + source + " | " + pipeline;
        List<List<Object>> expected = rows(query, false);
        assertThat(rows(query, true), equalTo(expected));
        assertThat("the source runs the pass for [" + query + "]", processedQueries(query), hasItem(startsWith("SourcePass[")));
    }

    private Set<String> processedQueries(String query) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.profile(true);
        request.pragmas(pragmas(true));
        Set<String> queries = new TreeSet<>();
        try (EsqlQueryResponse response = run(request)) {
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    if (operator.status() instanceof LuceneSourceOperator.Status status) {
                        queries.addAll(status.processedQueries());
                    }
                }
            }
        }
        return queries;
    }

    private List<List<Object>> rowsWithFilter(String query, boolean tree) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.filter(QueryBuilders.rangeQuery("id").lt(PARENTS / 2));
        request.pragmas(pragmas(tree));
        try (EsqlQueryResponse response = run(request)) {
            List<List<Object>> rows = new ArrayList<>();
            getValuesList(response).forEach(rows::add);
            return rows;
        }
    }

    private List<List<Object>> rows(String query, boolean tree) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.pragmas(pragmas(tree));
        try (EsqlQueryResponse response = run(request)) {
            List<List<Object>> rows = new ArrayList<>();
            getValuesList(response).forEach(rows::add);
            return rows;
        }
    }

    private static QueryPragmas pragmas(boolean tree) {
        Settings.Builder settings = Settings.builder().put("source_pass", tree);
        if (randomBoolean()) {
            settings.put("data_partitioning", randomFrom("shard", "segment", "doc"));
        }
        if (randomBoolean()) {
            settings.put("page_size", between(1, 64));
        }
        if (randomBoolean()) {
            settings.put("task_concurrency", between(1, 4));
        }
        return new QueryPragmas(settings.build());
    }
}
