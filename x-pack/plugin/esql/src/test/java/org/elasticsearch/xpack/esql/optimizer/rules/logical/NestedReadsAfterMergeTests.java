/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.MergedNestedPredicate;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergedNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.nestedAnalyzer;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;

/**
 * Which reads of a nested collection after a merge, a {@code FORK} or a subquery, work and which do not yet. The goal is that a nested
 * field behaves there like any other field, so {@link #NOT_SUPPORTED_YET} should become empty. It holds only queries that work with a
 * column in place of the collection: what no column can do either is no gap. A change that makes one of its queries work fails
 * {@link #testNotSupportedYet}, and moves that query to {@link #SUPPORTED}.
 * <p>
 * {@code KEEP items} is a gap this cannot show: it is no error, but the merged column is {@code null}.
 */
public class NestedReadsAfterMergeTests extends AbstractLogicalPlanOptimizerTests {
    private static final String FORK = "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | ";
    private static final String SUBQUERY = "FROM ne, (FROM ne | WHERE id == \"1\") | ";

    private static final String FILTER = "WHERE NESTED_ANY(items.qty > 1) | KEEP id";
    private static final String VALUE = "EVAL h = NESTED_ANY(items.qty > 1) | KEEP id, h";
    private static final String EXPAND = "NESTED_EXPAND items | KEEP id, items.sku";

    /** Each is run after a {@code FORK} and after a subquery. */
    private static final List<String> SUPPORTED_AFTER_BOTH = List.of(
        FILTER,
        VALUE,
        EXPAND,
        "WHERE NOT NESTED_ANY(items.qty > 1) | KEEP id",
        "WHERE NESTED_ANY(items.qty > 1) OR id == \"3\" | KEEP id",
        "WHERE NESTED_ANY(items, items.qty > 1 AND items.sku == \"a\") | KEEP id",
        "WHERE NESTED_ANY(items.qty > 1) | " + EXPAND,
        "NESTED_EXPAND items | WHERE items.qty > 1 | KEEP id, items.sku",
        "NESTED_EXPAND items | STATS s = SUM(items.qty) BY items.sku",
        "RENAME items AS i | WHERE NESTED_ANY(i.qty > 1) | KEEP id",
        "RENAME items AS i | NESTED_EXPAND i | KEEP id, i.sku",
        "LIMIT 10 | " + FILTER,
        "LIMIT 10 | " + VALUE,
        "SORT id | LIMIT 10 | " + FILTER,
        "SORT id | LIMIT 10 | " + VALUE,
        "LIMIT 1 BY id | " + FILTER,
        "LIMIT 1 BY id | " + VALUE,
        "SAMPLE 0.5 | " + FILTER,
        "SAMPLE 0.5 | " + VALUE,
        "SAMPLE 0.5 | " + EXPAND,
        "EVAL x = CONCAT(id, \"-\") | SAMPLE 0.5 | WHERE x != \"9-\" | " + EXPAND,
        "LOOKUP JOIN ne_lookup_note ON id | " + FILTER,
        "INLINE STATS c = COUNT(*) BY id | " + FILTER,
        "INLINE STATS c = COUNT(*) BY id | " + VALUE,
        "INLINE STATS c = COUNT(*) | " + FILTER,
        "INLINE STATS c = COUNT(*) | " + VALUE
    );

    /** Commands of each row on its own, and {@code IN} subqueries, which every read moves past. */
    private static final List<String> ROW_COMMANDS = List.of(
        "KEEP id, items",
        "DROP events",
        "EVAL x = CONCAT(id, \"-\")",
        "WHERE id != \"9\"",
        "SORT id",
        "MV_EXPAND id",
        "DISSECT id \"%{a}\"",
        "GROK id \"%{WORD:a}\"",
        "ENRICH languages ON id",
        "DISSECT id \"%{items.sku}-%{a}\"",
        "WHERE id IN (FROM ne_orders | KEEP id)",
        "WHERE id NOT IN (FROM ne_orders | KEEP id)",
        "WHERE id == \"1\" OR id IN (FROM ne_orders | KEEP id)",
        "NESTED_EXPAND events"
    );

    private static final List<String> SUPPORTED = List.of(
        "FROM ne | FORK (DROP items) (WHERE id == \"2\") | " + EXPAND,
        "FROM ne | FORK (LIMIT 5) (SORT id | LIMIT 2) | " + EXPAND,
        "FROM ne | FORK (STATS c = COUNT(*) BY id) (WHERE id == \"2\") | " + EXPAND,
        "FROM ne, (FROM ne) | FORK (WHERE id == \"1\") (WHERE id == \"2\") | " + EXPAND,
        "FROM ne, (FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | KEEP id, items) | " + FILTER,
        "FROM ne, (FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | KEEP id, items) | " + EXPAND,
        "FROM ne, (FROM ne_orders) | " + FILTER,
        "FROM ne, (FROM ne_orders) | " + EXPAND,
        "FROM ne_text, (FROM ne) | WHERE NESTED_ANY(MATCH(items.note, \"a\")) | KEEP id",
        "FROM ne_dates_millis, (FROM ne_dates_nanos) | WHERE NESTED_ANY(items.ts > \"2020-01-01T00:00:00Z\") | KEEP id",
        "FROM ne_dates_millis, (FROM ne_dates_nanos) | NESTED_EXPAND items | KEEP id, items.ts",
        "FROM ne_dates | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE NESTED_ANY(items.ts > \"2020-01-01T00:00:00Z\") | KEEP id",
        "FROM ne_counter, (FROM ne) | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
        "FROM ne, (FROM ne_qty_keyword) | " + EXPAND
    );

    /** A query that is refused with {@code error}, though {@code column}, the same query of a column, works. */
    private record Gap(String query, String error, String column) {}

    private static final List<Gap> NOT_SUPPORTED_YET = notSupportedYet();

    private static List<Gap> notSupportedYet() {
        String follow = "reads each row's nested documents, so it cannot follow [";
        String join = "LOOKUP JOIN ne_lookup_note ON id | ";
        String inlineStats = "INLINE STATS c = COUNT(*) BY id | ";
        List<Gap> gaps = new ArrayList<>();
        for (String merge : List.of(FORK, SUBQUERY)) {
            for (String command : List.of(
                "LIMIT 10 | ",
                "SORT id | LIMIT 10 | ",
                "LIMIT 1 BY id | ",
                "MV_EXPAND id | SAMPLE 0.5 | ",
                join
            )) {
                gaps.add(new Gap(merge + command + EXPAND, "NESTED_EXPAND " + follow, merge + command + "MV_EXPAND id | KEEP id"));
            }
            gaps.add(new Gap(merge + join + VALUE, "NESTED_ANY " + follow, merge + join + "EVAL h = id > \"1\" | KEEP id, h"));
            gaps.add(
                new Gap(
                    merge + inlineStats + EXPAND,
                    "NESTED_EXPAND " + follow + "INLINE STATS",
                    merge + inlineStats + "MV_EXPAND id | KEEP id"
                )
            );
        }
        String expanded = "FROM ne | FORK (NESTED_EXPAND items) (WHERE id == \"2\") | ";
        String expandedColumn = "FROM ne | FORK (MV_EXPAND id) (WHERE id == \"2\") | ";
        String notNested = "in a branch of the FORK or subquery it is not a nested field of that branch's index rows";
        gaps.add(new Gap(expanded + FILTER, notNested, expandedColumn + "WHERE id > \"1\" | KEEP id"));
        gaps.add(new Gap(expanded + EXPAND, notNested, expandedColumn + "MV_EXPAND id | KEEP id"));
        String joined = "FROM ne_orders | FORK (LOOKUP JOIN ne_lookup ON id) (WHERE true) | ";
        String joinedColumn = "FROM ne_orders | FORK (LOOKUP JOIN ne_lookup_note ON id) (WHERE true) | ";
        gaps.add(new Gap(joined + FILTER, "from a LOOKUP JOIN index", joinedColumn + "WHERE note == \"a\" | KEEP id"));
        gaps.add(new Gap(joined + "NESTED_EXPAND items | KEEP id", "from a LOOKUP JOIN index", joinedColumn + "MV_EXPAND note | KEEP id"));
        String types = "FROM ne, (FROM ne_qty_keyword) | ";
        String typesOfColumn = "FROM employees, (FROM employees_incompatible) | ";
        String conflict = "Column [items.qty] has conflicting data types in subqueries: [long, keyword]";
        gaps.add(
            new Gap(
                types + "EVAL h = NESTED_ANY(items.qty::long == 1) | KEEP h",
                conflict,
                typesOfColumn + "EVAL h = emp_no::long == 1 | KEEP h"
            )
        );
        gaps.add(
            new Gap(
                types + "NESTED_EXPAND items | EVAL x = items.qty::long | KEEP x",
                conflict,
                typesOfColumn + "EVAL x = emp_no::long | KEEP x"
            )
        );
        return gaps;
    }

    public NestedReadsAfterMergeTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    public void testSupported() {
        List<String> queries = new ArrayList<>(SUPPORTED);
        for (String merge : List.of(FORK, SUBQUERY)) {
            SUPPORTED_AFTER_BOTH.forEach(read -> queries.add(merge + read));
            for (String command : ROW_COMMANDS) {
                List.of(FILTER, VALUE, EXPAND).forEach(read -> queries.add(merge + command + " | " + read));
            }
        }
        List<String> failed = new ArrayList<>();
        for (String query : queries) {
            String error = error(query);
            if (error != null) {
                failed.add(query + " => " + error);
            }
        }
        assertThat(String.join("\n", failed), failed, empty());
    }

    public void testNotSupportedYet() {
        for (Gap gap : NOT_SUPPORTED_YET) {
            String error = error(gap.query());
            assertNotNull("This query now works, move it to the supported ones: " + gap.query(), error);
            assertThat(gap.query(), error, containsString(gap.error()));
            assertNull("A column cannot do this either, so it is no gap: " + gap.column(), error(gap.column()));
        }
    }

    /** Each branch samples its rows before it expands them: above the merge, the sample would be one of the nested objects. */
    public void testEachBranchSamplesBeforeItExpands() {
        for (String merge : List.of(FORK, SUBQUERY)) {
            LogicalPlan plan = optimized(merge + "SAMPLE 0.5 | " + EXPAND);
            List<NestedExpand> expansions = new ArrayList<>();
            plan.forEachDown(NestedExpand.class, expansions::add);
            assertThat(merge, expansions, hasSize(2));
            for (NestedExpand expansion : expansions) {
                assertTrue(merge, expansion.child().anyMatch(Sample.class::isInstance));
            }
            List<Sample> samples = new ArrayList<>();
            plan.forEachDown(Sample.class, samples::add);
            assertThat(merge, samples, hasSize(2));
        }
    }

    /** The error {@code query} is refused with, or {@code null} if each of its reads is moved into the branches. */
    private String error(String query) {
        LogicalPlan plan;
        try {
            plan = optimized(query);
        } catch (VerificationException e) {
            return e.getMessage();
        }
        assertFalse(query, plan.anyMatch(MergedNestedExpand.class::isInstance));
        plan.forEachExpressionDown(MergedNestedPredicate.class, predicate -> fail(query + " leaves " + predicate + " above the merge"));
        return null;
    }

    private LogicalPlan optimized(String query) {
        TransportVersion required = DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE;
        return optimize(
            nestedAnalyzer(minimumVersion.supports(required) ? minimumVersion : required).addAnalysisTestsEnrichResolution()
                .addEmployees()
                .addIndex("employees_incompatible", "mapping-default-incompatible.json")
                .query(query)
        );
    }
}
