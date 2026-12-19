/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperatorStatus;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.fetch.FetchService;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

/**
 * A runtime field is defined at the root of the mapping, so one named under a nested field is a column of the parent documents in
 * every query. {@code NESTED_EXPAND} repeats it on each row it makes of a parent.
 */
public class NestedExpandRuntimeFieldIT extends AbstractEsqlIntegTestCase {

    private static final String RUNTIME_FROM_SOURCE = """
        {
          "runtime": { "items.calc": { "type": "long" } },
          "properties": {
            "id": { "type": "keyword" },
            "items": { "type": "nested", "dynamic": false, "properties": { "qty": { "type": "long" } } }
          }
        }""";

    private static final String CHILD = """
        {
          "properties": {
            "id": { "type": "keyword" },
            "items": { "type": "nested", "properties": { "qty": { "type": "long" }, "calc": { "type": "long" } } }
          }
        }""";

    private static final String OBJECT = """
        {
          "properties": {
            "id": { "type": "keyword" },
            "items": { "properties": { "calc": { "type": "long" } } }
          }
        }""";

    private static final String DOC = """
        {"id": "a", "items": [{"qty": 1, "calc": 3}, {"qty": 2, "calc": 4}]}""";

    private static void requireNestedExpand() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    private void createIndex(String index, String mapping, boolean synthetic) {
        Settings.Builder settings = Settings.builder().put("index.number_of_shards", randomIntBetween(1, 2));
        if (synthetic) {
            settings.put("index.mapping.source.mode", "synthetic");
        }
        assertAcked(client().admin().indices().prepareCreate(index).setSettings(settings).setMapping(mapping));
        client().prepareIndex(index)
            .setId("1")
            .setSource(DOC, XContentType.JSON)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    private void assertRows(String query, List<List<Object>> expected) {
        try (var response = run(query)) {
            assertThat(query, getValuesList(response), equalTo(expected));
        }
    }

    public void testRuntimeFieldOfStoredSourceIsRepeatedOnEveryChildRow() {
        requireNestedExpand();
        createIndex("rt", RUNTIME_FROM_SOURCE, false);
        assertRows(
            "FROM rt | NESTED_EXPAND items | KEEP items.qty, items.calc | SORT items.qty",
            List.of(List.of(1L, List.of(3L, 4L)), List.of(2L, List.of(3L, 4L)))
        );
    }

    public void testRuntimeFieldOfSyntheticSourceIsRepeatedOnEveryChildRow() {
        requireNestedExpand();
        createIndex("rts", RUNTIME_FROM_SOURCE, true);
        assertRows(
            "FROM rts | NESTED_EXPAND items | KEEP items.qty, items.calc | SORT items.qty",
            List.of(List.of(1L, List.of(3L, 4L)), List.of(2L, List.of(3L, 4L)))
        );
    }

    public void testRuntimeFieldIsRepeatedOnTheRowsKeptBySortAndLimit() {
        requireNestedExpand();
        createIndex("rt", RUNTIME_FROM_SOURCE, randomBoolean());
        assertRows(
            "FROM rt | NESTED_EXPAND items | SORT items.qty DESC | LIMIT 1 | KEEP items.qty, items.calc",
            List.of(List.of(2L, List.of(3L, 4L)))
        );
    }

    public void testRuntimeFieldIsReadOncePerParent() {
        requireNestedExpand();
        createTwoParents();
        assertRuntimeFieldReadOncePerParent("FROM rt | NESTED_EXPAND items | KEEP id, items.qty, items.calc", 4);
    }

    public void testRuntimeFieldIsReadOncePerParentAfterAFilterOnTheChildren() {
        requireNestedExpand();
        createTwoParents();
        assertRuntimeFieldReadOncePerParent("FROM rt | NESTED_EXPAND items | WHERE items.qty > 0 | KEEP id, items.qty, items.calc", 4);
    }

    private void createTwoParents() {
        createIndex("rt", RUNTIME_FROM_SOURCE, randomBoolean());
        client().prepareIndex("rt")
            .setId("2")
            .setSource(DOC.replace("\"a\"", "\"b\""), XContentType.JSON)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    private void assertRuntimeFieldReadOncePerParent(String query, int rows) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.profile(true);
        try (EsqlQueryResponse response = run(request)) {
            assertThat(getValuesList(response), hasSize(rows));
            assertThat(query, rowsRead(response.profile().drivers(), "items.calc"), equalTo(2L));
        }
    }

    public void testRuntimeFieldIsReadOncePerParentWhenLateMaterializationReadsTheKeptColumns() {
        requireNestedExpand();
        assumeTrue("the test sets pragmas", canUseQueryPragmas());
        createTwoParents();
        List<DriverProfile> drivers = runSortedAndLimited(false);
        assertThat(rowsRead(drivers, "items.calc"), equalTo(2L));
        assertThat(rowsReadBy(drivers, ComputeService.REDUCE_DESCRIPTION, "id"), greaterThan(0L));
        assertThat(rowsReadBy(drivers, ComputeService.DATA_DESCRIPTION, "id"), equalTo(0L));
    }

    public void testRuntimeFieldIsReadOncePerParentWhenTheFetchPhaseReadsTheKeptColumns() {
        requireNestedExpand();
        assumeTrue("the test sets pragmas", canUseQueryPragmas());
        createTwoParents();
        List<DriverProfile> drivers = runSortedAndLimited(true);
        assertThat(rowsRead(drivers, "items.calc"), equalTo(2L));
        assertThat(rowsReadBy(drivers, FetchService.DESCRIPTION, "items.calc"), equalTo(2L));
        assertThat(rowsReadBy(drivers, FetchService.DESCRIPTION, "id"), equalTo(2L));
        assertThat(rowsReadBy(drivers, ComputeService.DATA_DESCRIPTION, "id"), equalTo(0L));
    }

    /**
     * Runs a query whose {@code SORT ... LIMIT} keeps three of the four child rows, so the columns it returns but does not sort
     * by are read after the cut, by node-level late materialization or by the fetch phase. Both parents are among the three rows.
     */
    private List<DriverProfile> runSortedAndLimited(boolean fetchPhase) {
        String query = "FROM rt | NESTED_EXPAND items | SORT items.qty | LIMIT 3 | KEEP id, items.qty, items.calc";
        Settings pragmas = Settings.builder()
            .put(QueryPragmas.NODE_LEVEL_REDUCTION.getKey(), true)
            .put(QueryPragmas.FETCH_PHASE.getKey(), fetchPhase)
            .build();
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query).pragmas(new QueryPragmas(pragmas)).profile(true);
        request.acceptedPragmaRisks(true);
        try (EsqlQueryResponse response = run(request)) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows, hasSize(3));
            for (List<Object> row : rows) {
                assertThat(row.get(2), equalTo(List.of(3L, 4L)));
            }
            return response.profile().drivers();
        }
    }

    private static long rowsRead(List<DriverProfile> drivers, String field) {
        long rowsRead = 0;
        for (DriverProfile driver : drivers) {
            rowsRead += rowsRead(driver, field);
        }
        return rowsRead;
    }

    private static long rowsReadBy(List<DriverProfile> drivers, String description, String field) {
        long rowsRead = 0;
        for (DriverProfile driver : drivers) {
            if (driver.description().equals(description)) {
                rowsRead += rowsRead(driver, field);
            }
        }
        return rowsRead;
    }

    private static long rowsRead(DriverProfile driver, String field) {
        long rowsRead = 0;
        for (OperatorStatus operator : driver.operators()) {
            if (readsField(operator.operator(), field) && operator.status() instanceof ValuesSourceReaderOperatorStatus status) {
                rowsRead += status.rowsReceived();
            }
        }
        return rowsRead;
    }

    /** Whether a {@code ValuesSourceReaderOperator[fields = [a, b]]} reads {@code field}. */
    private static boolean readsField(String operator, String field) {
        int start = operator.indexOf("[fields = [");
        if (operator.startsWith("ValuesSourceReaderOperator") == false || start < 0) {
            return false;
        }
        String fields = operator.substring(start + "[fields = [".length(), operator.indexOf(']', start + "[fields = [".length()));
        return Arrays.asList(fields.split(", ")).contains(field);
    }

    public void testRuntimeFieldIsAColumnOfAQueryWithNestedAny() {
        requireNestedExpand();
        createIndex("rt", RUNTIME_FROM_SOURCE, randomBoolean());
        assertRows("FROM rt | WHERE NESTED_ANY(items.qty > 1) | KEEP id, items.calc", List.of(List.of("a", List.of(3L, 4L))));
    }

    public void testRuntimeFieldIsAColumnWithoutNestedExpandOrNestedAny() {
        createIndex("rt", RUNTIME_FROM_SOURCE, randomBoolean());
        assertRows("FROM rt | KEEP id, items.calc", List.of(List.of("a", List.of(3L, 4L))));
        try (var response = run("FROM rt")) {
            assertThat(response.columns().stream().map(c -> c.name()).toList(), equalTo(List.of("id", "items.calc")));
        }
    }

    public void testRuntimeFieldAndAnObjectFieldOfTheSameNameAreBothReadWithoutNestedExpand() {
        createIndex("rt", RUNTIME_FROM_SOURCE, randomBoolean());
        createIndex("obj", OBJECT, false);
        assertRows(
            "FROM rt, obj METADATA _index | KEEP _index, items.calc | SORT _index",
            List.of(List.of("obj", List.of(3L, 4L)), List.of("rt", List.of(3L, 4L)))
        );
        assertRows("FROM rt, obj | WHERE items.calc IS NULL | STATS n = COUNT(*)", List.of(List.of(0L)));
    }

    public void testRuntimeFieldWithoutNestedExpandIsNullInAnIndexWhereTheNameIsANestedChild() {
        createRuntimeAndChildIndices();
        assertRows(
            "FROM rt, mp METADATA _index | KEEP _index, id, items.calc | SORT _index, id",
            List.of(
                Arrays.asList("mp", "a", null),
                Arrays.asList("mp", "b", null),
                List.of("rt", "a", List.of(3L, 4L)),
                Arrays.asList("rt", "b", null)
            )
        );
        assertRows(
            "FROM rt, mp METADATA _index | WHERE items.calc IS NOT NULL | STATS n = COUNT(*) BY _index, id",
            List.of(List.of(1L, "rt", "a"))
        );
    }

    public void testRuntimeFieldBeforeTheExpansion() {
        requireNestedExpand();
        createIndex("rts", RUNTIME_FROM_SOURCE, true);
        assertRows(
            "FROM rts | EVAL c = MV_MAX(items.calc) | NESTED_EXPAND items | KEEP id, items.qty, c | SORT items.qty",
            List.of(List.of("a", 1L, 4L), List.of("a", 2L, 4L))
        );
        assertRows("FROM rts | WHERE MV_MAX(items.calc) > 3 | NESTED_EXPAND items | STATS n = COUNT(*)", List.of(List.of(2L)));
        assertRows("FROM rts | WHERE MV_MAX(items.calc) > 4 | NESTED_EXPAND items | STATS n = COUNT(*)", List.of(List.of(0L)));
    }

    public void testRuntimeFieldAfterTheExpansion() {
        requireNestedExpand();
        createIndex("rt", RUNTIME_FROM_SOURCE, randomBoolean());
        assertRows(
            "FROM rt | NESTED_EXPAND items | EVAL m = MV_MAX(items.calc) | KEEP items.qty, m | SORT items.qty",
            List.of(List.of(1L, 4L), List.of(2L, 4L))
        );
        assertRows("FROM rt | NESTED_EXPAND items | STATS c = COUNT(items.qty), m = MAX(items.calc) BY id", List.of(List.of(2L, 4L, "a")));
    }

    public void testRuntimeFieldOfStoredSourceCanBeTestedForNullAndNotNull() {
        requireNestedExpand();
        assertNullChecks(false);
    }

    public void testRuntimeFieldOfSyntheticSourceCanBeTestedForNullAndNotNull() {
        requireNestedExpand();
        assertNullChecks(true);
    }

    private void assertNullChecks(boolean synthetic) {
        createIndex("rt", RUNTIME_FROM_SOURCE, synthetic);
        client().prepareIndex("rt")
            .setId("2")
            .setSource("{\"id\": \"b\"}", XContentType.JSON)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        assertRows("FROM rt | WHERE items.calc IS NOT NULL | NESTED_EXPAND items | STATS n = COUNT(*) BY id", List.of(List.of(2L, "a")));
        assertRows("FROM rt | WHERE items.calc IS NULL | NESTED_EXPAND items | STATS n = COUNT(*) BY id", List.of(List.of(1L, "b")));
        assertRows("FROM rt | NESTED_EXPAND items | WHERE items.calc IS NOT NULL | STATS n = COUNT(*)", List.of(List.of(2L)));
        assertRows("FROM rt | NESTED_EXPAND items | WHERE items.calc IS NULL | STATS n = COUNT(*)", List.of(List.of(1L)));
    }

    public void testRuntimeFieldAndAnUndeclaredNameUnderTheCollectionStayParentColumns() {
        requireNestedExpand();
        createIndex("rt", RUNTIME_FROM_SOURCE, false);
        try (
            var response = run("SET unmapped_fields=\"load\"; FROM rt | NESTED_EXPAND items | KEEP items.qty, items.calc, items.undeclared")
        ) {
            assertThat(
                response.columns().stream().map(c -> c.name()).toList(),
                equalTo(List.of("items.qty", "items.calc", "items.undeclared"))
            );
            assertThat(response.columns().get(1).outputType(), equalTo(DataType.LONG.outputType()));
        }
    }

    public void testRuntimeFieldInOneIndexAndChildInAnotherIsAnErrorOnlyWhenUsed() {
        requireNestedExpand();
        createIndex("rt", RUNTIME_FROM_SOURCE, randomBoolean());
        createIndex("mp", CHILD, false);
        createIndex("kw", CHILD.replace("\"calc\": { \"type\": \"long\" }", "\"calc\": { \"type\": \"keyword\" }"), false);
        for (String indices : List.of("rt, mp", "rt, kw")) {
            assertRows(
                "FROM " + indices + " METADATA _index | NESTED_EXPAND items | KEEP _index, items.qty | SORT _index, items.qty",
                List.of(List.of(indices.substring(4), 1L), List.of(indices.substring(4), 2L), List.of("rt", 1L), List.of("rt", 2L))
            );
            VerificationException e = expectThrows(
                VerificationException.class,
                () -> run("FROM " + indices + " | NESTED_EXPAND items | EVAL c = TO_STRING(items.calc) | KEEP c").close()
            );
            assertThat(
                e.getMessage(),
                containsString(
                    "NESTED_EXPAND cannot read [items.calc]: it is a runtime field in some indices and a field of nested [items] in others"
                )
            );
        }
    }

    private void createRuntimeAndChildIndices() {
        createIndex("rt", RUNTIME_FROM_SOURCE, randomBoolean());
        createIndex("mp", CHILD, false);
        for (String index : List.of("rt", "mp")) {
            client().prepareIndex(index)
                .setId("2")
                .setSource("{\"id\": \"b\", \"items\": [{\"qty\": 9}]}", XContentType.JSON)
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .get();
        }
    }

    public void testPredicateBeforeTheExpansionOnlyMatchesTheIndexThatOwnsTheNameAsAParentField() {
        requireNestedExpand();
        createRuntimeAndChildIndices();
        assertRows(
            "FROM rt, mp METADATA _index | WHERE items.calc IS NOT NULL | NESTED_EXPAND items | STATS n = COUNT(*) BY _index, id",
            List.of(List.of(2L, "rt", "a"))
        );
        assertRows(
            "FROM rt, mp METADATA _index | WHERE items.calc IS NULL | NESTED_EXPAND items "
                + "| STATS n = COUNT(*) BY _index, id | SORT _index, id",
            List.of(List.of(2L, "mp", "a"), List.of(1L, "mp", "b"), List.of(1L, "rt", "b"))
        );
    }

    public void testRenamedRuntimeFieldKeepsTheParentValueAndTheChildTakesTheName() {
        requireNestedExpand();
        createRuntimeAndChildIndices();
        assertRows(
            "FROM rt, mp METADATA _index | RENAME items.calc AS saved | NESTED_EXPAND items "
                + "| KEEP _index, id, items.qty, items.calc, saved | SORT _index, id, items.qty",
            List.of(
                Arrays.asList("mp", "a", 1L, 3L, null),
                Arrays.asList("mp", "a", 2L, 4L, null),
                Arrays.asList("mp", "b", 9L, null, null),
                Arrays.asList("rt", "a", 1L, null, List.of(3L, 4L)),
                Arrays.asList("rt", "a", 2L, null, List.of(3L, 4L)),
                Arrays.asList("rt", "b", 9L, null, null)
            )
        );
    }

    public void testChildWithoutARuntimeFieldOfTheSameNameStillExpands() {
        requireNestedExpand();
        createIndex("mp", CHILD, false);
        assertRows(
            "FROM mp | NESTED_EXPAND items | KEEP items.qty, items.calc | SORT items.qty",
            List.of(List.of(1L, 3L), List.of(2L, 4L))
        );
    }
}
