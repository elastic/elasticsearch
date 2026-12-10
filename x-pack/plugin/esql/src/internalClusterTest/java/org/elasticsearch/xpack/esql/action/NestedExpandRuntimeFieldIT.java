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
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

/**
 * A runtime field is defined at the root of the mapping, so one named under a nested field is a field of the parent documents:
 * an ordinary column before and after {@code NESTED_EXPAND}, repeated on each row the command makes of a parent.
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

    private static final String DOC = """
        {"id": "a", "items": [{"qty": 1, "calc": 3}, {"qty": 2, "calc": 4}]}""";

    @Before
    public void requireNestedExpand() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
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
        createIndex("rt", RUNTIME_FROM_SOURCE, false);
        assertRows(
            "FROM rt | NESTED_EXPAND items | KEEP items.qty, items.calc | SORT items.qty",
            List.of(List.of(1L, List.of(3L, 4L)), List.of(2L, List.of(3L, 4L)))
        );
    }

    public void testRuntimeFieldOfSyntheticSourceIsRepeatedOnEveryChildRow() {
        createIndex("rts", RUNTIME_FROM_SOURCE, true);
        assertRows(
            "FROM rts | NESTED_EXPAND items | KEEP items.qty, items.calc | SORT items.qty",
            List.of(List.of(1L, List.of(3L, 4L)), List.of(2L, List.of(3L, 4L)))
        );
    }

    public void testTheSameColumnWithAndWithoutTheCommand() {
        boolean synthetic = randomBoolean();
        createIndex("rt", RUNTIME_FROM_SOURCE, synthetic);
        List<Object> value = List.of(3L, 4L);
        assertRows("FROM rt | KEEP id, items.calc", List.of(List.of("a", value)));
        assertRows("FROM rt | NESTED_EXPAND items | KEEP id, items.calc | LIMIT 1", List.of(List.of("a", value)));
        try (
            var withoutCommand = run("FROM rt | KEEP id, items.calc");
            var withCommand = run("FROM rt | NESTED_EXPAND items | KEEP id, items.calc")
        ) {
            assertThat(withCommand.columns(), equalTo(withoutCommand.columns()));
            assertThat(withoutCommand.columns().get(1).outputType(), equalTo(DataType.LONG.outputType()));
        }
    }

    public void testRuntimeFieldIsReadOncePerParent() {
        createTwoParents();
        assertRuntimeFieldReadOncePerParent("FROM rt | NESTED_EXPAND items | KEEP id, items.qty, items.calc", 4);
    }

    public void testRuntimeFieldIsReadOncePerParentAfterAFilterOnTheChildren() {
        createTwoParents();
        assertRuntimeFieldReadOncePerParent("FROM rt | NESTED_EXPAND items | WHERE items.qty > 0 | KEEP id, items.qty, items.calc", 4);
    }

    private void createTwoParents() {
        createIndex("rt", RUNTIME_FROM_SOURCE, false);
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
        assumeTrue("the test sets pragmas", canUseQueryPragmas());
        createTwoParents();
        List<DriverProfile> drivers = runSortedAndLimited(false);
        assertThat(rowsRead(drivers, "items.calc"), equalTo(2L));
        assertThat(rowsReadBy(drivers, "node_reduce", "id"), greaterThan(0L));
        assertThat(rowsReadBy(drivers, "data", "id"), equalTo(0L));
    }

    public void testRuntimeFieldIsReadOncePerParentWhenTheFetchPhaseReadsTheKeptColumns() {
        assumeTrue("the test sets pragmas", canUseQueryPragmas());
        assumeTrue("the fetch phase needs its feature flag", EsqlFlags.FETCH_PHASE_FEATURE_FLAG.isEnabled());
        createTwoParents();
        List<DriverProfile> drivers = runSortedAndLimited(true);
        assertThat(rowsRead(drivers, "items.calc"), equalTo(2L));
        assertThat(rowsReadBy(drivers, FetchService.DESCRIPTION, "items.calc"), equalTo(2L));
        assertThat(rowsReadBy(drivers, FetchService.DESCRIPTION, "id"), equalTo(2L));
        assertThat(rowsReadBy(drivers, "data", "id"), equalTo(0L));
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

    public void testRuntimeFieldBeforeTheExpansion() {
        createIndex("rts", RUNTIME_FROM_SOURCE, true);
        assertRows(
            "FROM rts | EVAL c = MV_MAX(items.calc) | NESTED_EXPAND items | KEEP id, items.qty, c | SORT items.qty",
            List.of(List.of("a", 1L, 4L), List.of("a", 2L, 4L))
        );
        assertRows("FROM rts | WHERE MV_MAX(items.calc) > 3 | NESTED_EXPAND items | STATS n = COUNT(*)", List.of(List.of(2L)));
        assertRows("FROM rts | WHERE MV_MAX(items.calc) > 4 | NESTED_EXPAND items | STATS n = COUNT(*)", List.of(List.of(0L)));
    }

    public void testRuntimeFieldAfterTheExpansion() {
        createIndex("rt", RUNTIME_FROM_SOURCE, randomBoolean());
        assertRows(
            "FROM rt | NESTED_EXPAND items | EVAL m = MV_MAX(items.calc) | KEEP items.qty, m | SORT items.qty",
            List.of(List.of(1L, 4L), List.of(2L, 4L))
        );
        assertRows("FROM rt | NESTED_EXPAND items | STATS c = COUNT(items.qty), m = MAX(items.calc) BY id", List.of(List.of(2L, 4L, "a")));
    }

    public void testRuntimeFieldOfStoredSourceCanBeTestedForNullAndNotNull() {
        assertNullChecks(false);
    }

    public void testRuntimeFieldOfSyntheticSourceCanBeTestedForNullAndNotNull() {
        assertNullChecks(true);
    }

    private void assertNullChecks(boolean synthetic) {
        createIndex("rt", RUNTIME_FROM_SOURCE, synthetic);
        client().prepareIndex("rt")
            .setId("2")
            .setSource("{\"id\": \"b\"}", XContentType.JSON)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        assertRows("FROM rt | WHERE items.calc IS NOT NULL | KEEP id", List.of(List.of("a")));
        assertRows("FROM rt | WHERE items.calc IS NULL | KEEP id", List.of(List.of("b")));
        assertRows("FROM rt | NESTED_EXPAND items | WHERE items.calc IS NOT NULL | STATS n = COUNT(*)", List.of(List.of(2L)));
        assertRows("FROM rt | NESTED_EXPAND items | WHERE items.calc IS NULL | STATS n = COUNT(*)", List.of(List.of(1L)));
    }

    public void testRuntimeFieldAndAnUndeclaredNameUnderTheCollectionStayParentColumns() {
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

    public void testRuntimeFieldInOneIndexAndChildInAnotherGivesEachIndexItsOwnValues() {
        createIndex("rt", RUNTIME_FROM_SOURCE, randomBoolean());
        createIndex("mp", CHILD, false);
        assertRows(
            "FROM rt, mp METADATA _index | NESTED_EXPAND items | KEEP _index, items.qty, items.calc | SORT _index, items.qty",
            List.of(List.of("mp", 1L, 3L), List.of("mp", 2L, 4L), List.of("rt", 1L, List.of(3L, 4L)), List.of("rt", 2L, List.of(3L, 4L)))
        );
    }

    public void testTheValueKeptForAMergedNameIsNotAColumn() {
        createIndex("rt", RUNTIME_FROM_SOURCE, false);
        createIndex("mp", CHILD, false);
        try (var response = run("FROM rt, mp | NESTED_EXPAND items")) {
            List<String> names = response.columns().stream().map(c -> c.name()).toList();
            assertThat(names, equalTo(List.of("id", "items.qty", "items.calc")));
        }
    }

    public void testMergedNameCanBeUsedAfterTheExpansion() {
        createIndex("rt", RUNTIME_FROM_SOURCE, false);
        createIndex("mp", CHILD, false);
        assertRows(
            "FROM rt, mp METADATA _index | NESTED_EXPAND items | WHERE MV_MAX(items.calc) == 4 "
                + "| STATS n = COUNT(*) BY _index | SORT _index",
            List.of(List.of(1L, "mp"), List.of(2L, "rt"))
        );
    }

    public void testRuntimeFieldInOneIndexAndChildOfAnotherTypeInAnotherIsAnErrorOnlyWhenUsed() {
        createIndex("rt", RUNTIME_FROM_SOURCE, false);
        createIndex("kw", CHILD.replace("\"calc\": { \"type\": \"long\" }", "\"calc\": { \"type\": \"keyword\" }"), false);
        assertRows(
            "FROM rt, kw | NESTED_EXPAND items | KEEP id, items.qty | SORT items.qty",
            List.of(List.of("a", 1L), List.of("a", 1L), List.of("a", 2L), List.of("a", 2L))
        );
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("FROM rt, kw | NESTED_EXPAND items | EVAL c = TO_STRING(items.calc) | KEEP c").close()
        );
        assertThat(
            e.getMessage(),
            containsString(
                "NESTED_EXPAND cannot read [items.calc]: it is a runtime field of type [long] in some indices and a field of "
                    + "nested [items] of type [keyword] in others"
            )
        );
    }

    public void testRuntimeFieldInOneIndexAndChildInAnotherIsTheOrdinaryColumnOfTheFirstWithoutTheCommand() {
        createIndex("rt", RUNTIME_FROM_SOURCE, false);
        createIndex("mp", CHILD, false);
        assertRows(
            "FROM rt, mp METADATA _index | KEEP _index, items.calc | SORT _index",
            List.of(Arrays.asList("mp", null), List.of("rt", List.of(3L, 4L)))
        );
    }

    private void indexWithoutChildValue(String index) {
        client().prepareIndex(index)
            .setId("2")
            .setSource("{\"id\": \"b\", \"items\": [{\"qty\": 9}]}", XContentType.JSON)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    private void createRuntimeAndChildIndices() {
        createIndex("rt", RUNTIME_FROM_SOURCE, randomBoolean());
        createIndex("mp", CHILD, false);
        indexWithoutChildValue("rt");
        indexWithoutChildValue("mp");
    }

    public void testPredicateBeforeTheExpansionOnlyMatchesTheIndexThatOwnsTheNameAsAParentField() {
        createRuntimeAndChildIndices();
        assertRows(
            "FROM rt, mp METADATA _index | WHERE items.calc IS NOT NULL | KEEP _index, id | SORT _index, id",
            List.of(List.of("rt", "a"))
        );
        assertRows(
            "FROM rt, mp METADATA _index | WHERE items.calc IS NULL | KEEP _index, id | SORT _index, id",
            List.of(List.of("mp", "a"), List.of("mp", "b"), List.of("rt", "b"))
        );
        assertRows(
            "FROM rt, mp METADATA _index | WHERE MV_MAX(items.calc) > 3 | KEEP _index, id | SORT _index, id",
            List.of(List.of("rt", "a"))
        );
    }

    public void testPredicateAfterTheExpansionSeesEachIndexOwnValues() {
        createRuntimeAndChildIndices();
        assertRows(
            "FROM rt, mp METADATA _index | NESTED_EXPAND items | WHERE items.calc IS NOT NULL "
                + "| STATS n = COUNT(*) BY _index | SORT _index",
            List.of(List.of(2L, "mp"), List.of(2L, "rt"))
        );
        assertRows(
            "FROM rt, mp METADATA _index | NESTED_EXPAND items | WHERE items.calc IS NULL | STATS n = COUNT(*) BY _index | SORT _index",
            List.of(List.of(1L, "mp"), List.of(1L, "rt"))
        );
        assertRows(
            "FROM rt, mp METADATA _index | NESTED_EXPAND items | WHERE MV_MAX(items.calc) == 4 "
                + "| STATS n = COUNT(*) BY _index | SORT _index",
            List.of(List.of(1L, "mp"), List.of(2L, "rt"))
        );
    }

    public void testPredicateOnTheRuntimeFieldBeforeAndAfterTheExpansionAgreeForTheIndexThatOwnsIt() {
        createRuntimeAndChildIndices();
        assertRows("FROM rt | WHERE items.calc IS NULL | NESTED_EXPAND items | STATS n = COUNT(*)", List.of(List.of(1L)));
        assertRows("FROM rt | NESTED_EXPAND items | WHERE items.calc IS NULL | STATS n = COUNT(*)", List.of(List.of(1L)));
    }

    public void testChildWithoutARuntimeFieldOfTheSameNameStillExpands() {
        createIndex("mp", CHILD, false);
        assertRows(
            "FROM mp | NESTED_EXPAND items | KEEP items.qty, items.calc | SORT items.qty",
            List.of(List.of(1L, 3L), List.of(2L, 4L))
        );
    }
}
