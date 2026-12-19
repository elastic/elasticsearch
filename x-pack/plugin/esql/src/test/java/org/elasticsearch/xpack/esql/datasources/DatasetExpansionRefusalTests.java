/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandDatasetTests;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandDatasetTests.withRenames;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * The coordinator refuses every dataset expansion left in the optimized plan, for now. When something keeps the expansion
 * from moving into the dataset's scan, the error says why. An expansion the optimizer removes is not refused. The datasets
 * are those of {@link AnalyzerNestedExpandDatasetTests}.
 */
public class DatasetExpansionRefusalTests extends AbstractLogicalPlanOptimizerTests {

    public DatasetExpansionRefusalTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
    }

    /**
     * With {@code LIMIT 0} before the expansion, the optimizer leaves the expansion above an empty input. The coordinator
     * then refuses it like any other dataset expansion left in the plan, without a reason of its own.
     */
    public void testNoRowsBefore() {
        for (String query : List.of(
            "FROM ds | LIMIT 0 | NESTED_EXPAND items",
            "FROM ds | LIMIT 0 | EVAL x = CONCAT(id, \"a\") | NESTED_EXPAND items"
        )) {
            LogicalPlan analyzed = analyze(query);
            VerificationException e = expectThrows(VerificationException.class, () -> coordinatorOptimize(analyzed));
            assertThat(query, e.getMessage(), containsString("NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]"));
            assertThat(query, e.getMessage(), not(containsString("cannot")));
        }
    }

    /** The optimizer removes the expansion when no rows reach it or none are wanted from it. The query returns no rows. */
    public void testExpansionTheOptimizerRemovesIsNotRefused() {
        for (String query : List.of("FROM ds | WHERE false | NESTED_EXPAND items", "FROM ds | NESTED_EXPAND items | LIMIT 0")) {
            LogicalPlan optimized = coordinatorOptimize(analyze(query));
            assertThat(query, optimized.collect(DatasetNestedExpand.class), empty());
            assertThat(query, optimized, instanceOf(LocalRelation.class));
        }
    }

    /**
     * A limit before the expansion is refused unless a limit right after the expansion keeps no more rows. The message says
     * so. The implicit limit of the query counts as the limit after it.
     */
    public void testLimitBeforeIsRefused() {
        assertRefused(
            analyze("FROM ds | LIMIT 2 | NESTED_EXPAND items"),
            "line 1:21: [LIMIT 2] cannot run before [NESTED_EXPAND items] on a dataset unless a LIMIT of at most 2 comes right "
                + "after the expansion, with no WHERE between the two limits"
        );
        assertRefused(analyze("FROM ds | LIMIT 2 | NESTED_EXPAND items | LIMIT 5"), "[LIMIT 2] cannot run before");
        assertRefused(analyze("FROM ds | LIMIT 10 | NESTED_EXPAND items | WHERE items.qty > 1 | LIMIT 5"), "[LIMIT 10] cannot run before");
        // The filter between the two limits can drop some of the ten rows
        assertRefused(analyze("FROM ds | LIMIT 10 | WHERE id == \"1\" | NESTED_EXPAND items | LIMIT 5"), "[LIMIT 10] cannot run before");
        // The optimizer copies LIMIT 5 below the expansion and lowers the copy to 2 rows. LIMIT 2 is the limit in the way
        for (String between : List.of("WHERE id == \"1\"", "SAMPLE 0.5")) {
            assertRefused(
                analyze("FROM ds | LIMIT 2 | " + between + " | NESTED_EXPAND items | LIMIT 5"),
                "[LIMIT 2] cannot run before [NESTED_EXPAND items] on a dataset unless a LIMIT of at most 2 comes right "
                    + "after the expansion, with no WHERE between the two limits"
            );
        }
        // Nothing limits the rows above the expansion, so even the largest limit before it is refused
        assertRefused(
            analyze("FROM ds | LIMIT 2147483647 | NESTED_EXPAND items | STATS c = COUNT(*)"),
            "[LIMIT 2147483647] cannot run before [NESTED_EXPAND items] on a dataset unless a LIMIT of at most 2147483647"
        );
        // Each of these keeps no more rows after the expansion than before it, so no reason is given
        for (String query : List.of(
            "FROM ds | LIMIT 2 | NESTED_EXPAND items | LIMIT 2",
            "FROM ds | LIMIT 10 | EVAL x = CONCAT(id, \"a\") | NESTED_EXPAND items | LIMIT 5"
        )) {
            assertNotSupportedYet(query);
        }
    }

    public void testOtherCommandsBeforeAreRefused() {
        for (String command : List.of("SAMPLE 0.5", "MV_EXPAND id")) {
            assertRefused(
                analyze("FROM ds | " + command + " | NESTED_EXPAND items"),
                "[" + command + "] cannot run before [NESTED_EXPAND items]"
            );
        }
        // These are refused as any other command, not as a limit
        for (String command : List.of("LIMIT 2 BY id", "LOOKUP JOIN ne_lookup ON id", "SORT id | LIMIT 5")) {
            String message = assertRefused(
                analyze("FROM ds | " + command + " | NESTED_EXPAND items"),
                "cannot run before [NESTED_EXPAND items]"
            );
            assertThat(message, not(containsString("unless")));
        }
    }

    /** The error names the first command the expansion cannot move below, before any column name of the dataset. */
    public void testReasonIsTheFirstCommandTheExpansionCannotMoveBelow() {
        // ds_dots has a column named items.sku, which would also refuse the expansion if the walk got that far
        assertRefused(
            analyze("FROM ds_dots | SAMPLE 0.5 | NESTED_EXPAND items | KEEP items.sku"),
            "[SAMPLE 0.5] cannot run before [NESTED_EXPAND items] on a dataset"
        );
        assertRefused(
            analyze("FROM ds | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items"),
            "[LOOKUP JOIN ne_lookup ON id] cannot run before [NESTED_EXPAND items] on a dataset"
        );
    }

    /** A command that cannot run on element rows comes before one the expansion cannot move below. Its reason is given. */
    public void testReasonOfACommandAboveTheOneThatStopsTheMove() {
        assertRefused(
            analyze("FROM ds | SAMPLE 0.5 | DISSECT id \"%{items.sku} %{b}\" | NESTED_EXPAND items | KEEP items.sku, b"),
            "[NESTED_EXPAND items] adds a column [items.sku], so the query cannot use another column of that name before it"
        );
    }

    public void testTwoColumnsInOneChainAreRefused() {
        assertRefused(
            analyze("FROM ds | NESTED_EXPAND items | NESTED_EXPAND events"),
            "line 1:33: a query can expand one column of a dataset, not both [items] and [events]"
        );
    }

    /** Expansions in separate chains are checked separately. Neither is refused because of the other. */
    public void testExpansionsInSeparateChainsAreNotRefusedForEachOther() {
        List<String> queries = new ArrayList<>(
            List.of(
                "FROM ds | FORK (NESTED_EXPAND items | KEEP id, items.sku) (NESTED_EXPAND events | KEEP id)",
                "FROM ds | NESTED_EXPAND items | INLINE STATS c = COUNT(*) BY id | KEEP id, c, items.sku",
                "FROM ds | NESTED_EXPAND items | LOOKUP JOIN ne_lookup ON id",
                "FROM ds | NESTED_EXPAND items | WHERE id IN (FROM ne_orders | KEEP id)"
            )
        );
        if (EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled()) {
            queries.add("FROM ne_orders | LEFT OUTER JOIN (FROM ds | NESTED_EXPAND items | KEEP id, items.sku) ON id");
        }
        for (String query : queries) {
            VerificationException e = expectThrows(VerificationException.class, () -> coordinatorOptimize(analyze(query)));
            assertThat(query, e.getMessage(), containsString("NESTED_EXPAND is not supported on a dataset yet"));
            assertThat(query, e.getMessage(), not(containsString("cannot")));
            assertThat(query, e.getMessage(), not(containsString("not both")));
        }
    }

    /** Below a rename the column has its name before the rename, and a filter there cannot use it under that name either. */
    public void testColumnUsedElsewhereIsRefused() {
        assertRefused(
            analyze("FROM ds | WHERE items IS NOT NULL | NESTED_EXPAND items"),
            "[WHERE items IS NOT NULL] cannot use [items], which [NESTED_EXPAND items] expands"
        );
        assertRefused(
            analyze("FROM ds | WHERE items IS NOT NULL | RENAME items AS i | NESTED_EXPAND i"),
            "[WHERE items IS NOT NULL] cannot use [items], which [NESTED_EXPAND i] expands"
        );
    }

    /**
     * The scan finds columns by their names in the file. So a dataset column named {@code items.sku} is refused even when the
     * query does not read it.
     */
    public void testDatasetColumnNamedLikeAnElementFieldIsRefused() {
        String message = "[NESTED_EXPAND items] cannot add the column [items.sku]: its name in the dataset is [items.sku], "
            + "which the column [items.sku] also uses";
        for (String tail : List.of("", " | KEEP items.sku", " | STATS c = COUNT(*) BY items.sku")) {
            String expand = " | NESTED_EXPAND items" + tail;
            assertRefused(analyze("FROM ds_dots" + expand), message);
            // Here the column's name in the file is code, and only its name in the query, items.sku, clashes
            assertRefused(withRenames(analyze("FROM ds_dots" + expand), Map.of("items.sku", "code")), message);
        }
        assertRefused(analyze("FROM ds_dots | WHERE items.sku > 1 | NESTED_EXPAND items | KEEP items.sku"), message);
        assertRefused(
            analyze("FROM ds_dots | RENAME items AS i | NESTED_EXPAND i | KEEP i.sku"),
            "[NESTED_EXPAND i] cannot add the column [i.sku]: its name in the dataset is [items.sku], "
                + "which the column [items.sku] also uses"
        );
        // Here the name in the file of id, items.sku, clashes
        assertRefused(
            withRenames(analyze("FROM ds | NESTED_EXPAND items | KEEP items.sku"), Map.of("id", "items.sku")),
            "[NESTED_EXPAND items] cannot add the column [items.sku]: its name in the dataset is [items.sku], "
                + "which the column [id] also uses"
        );
    }

    /**
     * The query cannot read a column whose name in the file is below the column to expand, such as {@code items.sku} under
     * {@code items}. The reader would take it for an element field, or refuse it.
     */
    public void testColumnReadBelowTheExpandedColumnIsRefused() {
        // The query does not read the element field sku, yet the scan would read it in place of the column items.sku
        assertRefused(
            analyze("FROM ds_dots | EVAL x = items.sku + 1 | NESTED_EXPAND items | KEEP x"),
            "[NESTED_EXPAND items] cannot expand [items] while the query reads the column [items.sku]: its name in the dataset is "
                + "[items.sku], which is below that of the expanded column"
        );
        // The same for a filter on id, whose name in the file is items.total: the filter would go to the reader
        assertRefused(
            withRenames(analyze("FROM ds | WHERE id == \"1\" | NESTED_EXPAND items | KEEP items.sku"), Map.of("id", "items.total")),
            "[NESTED_EXPAND items] cannot expand [items] while the query reads the column [id]: its name in the dataset is "
                + "[items.total], which is below that of the expanded column"
        );
    }

    public void testDatasetColumnWithTheExpandedColumnsNameIsRefused() {
        assertRefused(
            withRenames(analyze("FROM ds | NESTED_EXPAND items | KEEP items.sku"), Map.of("id", "items")),
            "[NESTED_EXPAND items] cannot expand [items]: its name in the dataset is [items], which the column [id] also uses"
        );
    }

    /** Between the commands a row holds one column of each name, so the query cannot make its own {@code items.sku}. */
    public void testQueryColumnNamedLikeAnElementFieldIsRefused() {
        assertRefused(
            analyze("FROM ds | DISSECT id \"%{items.sku} %{b}\" | WHERE items.sku > b | NESTED_EXPAND items | KEEP items.sku"),
            "[NESTED_EXPAND items] adds a column [items.sku], so the query cannot use another column of that name before it"
        );
    }

    /** Any other dataset expansion left in the plan is refused for now, without a reason of its own. */
    public void testEveryOtherExpansionIsRefusedForNow() {
        assertRefused(
            analyze("FROM ds | NESTED_EXPAND items | KEEP id, items.sku"),
            "line 1:11: NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]"
        );
    }

    /**
     * Commands that run on each row alone, as {@code DISSECT}, {@code GROK} and the commands that add several columns do, can
     * sit between the expansion and the dataset.
     */
    public void testCommandsThatRunOnEachRowGiveNoReason() {
        for (String command : List.of("DISSECT id \"%{a} %{b}\"", "GROK id \"%{WORD:a}\"", "URI_PARTS u = id")) {
            assertNotSupportedYet("FROM ds | " + command + " | NESTED_EXPAND items");
        }
    }

    /**
     * A dataset whose list column has another name in the file. The element columns' names in the file start with that name,
     * and the error gives it.
     */
    public void testListColumnWithAnotherNameInTheFile() {
        String query = "FROM ds | NESTED_EXPAND items | KEEP items.sku";
        assertRefused(
            withRenames(analyze(query), Map.of("items", "lst", "id", "lst.sku")),
            "[NESTED_EXPAND items] cannot add the column [items.sku]: its name in the dataset is [lst.sku], "
                + "which the column [id] also uses"
        );
        assertRefused(
            withRenames(analyze(query), Map.of("items", "lst", "id", "lst")),
            "[NESTED_EXPAND items] cannot expand [items]: its name in the dataset is [lst], which the column [id] also uses"
        );
        assertRefused(
            withRenames(
                analyze("FROM ds | WHERE id == \"1\" | NESTED_EXPAND items | KEEP items.sku"),
                Map.of("items", "lst", "id", "lst.total")
            ),
            "[NESTED_EXPAND items] cannot expand [items] while the query reads the column [id]: its name in the dataset is "
                + "[lst.total], which is below that of the expanded column"
        );
        // ds_dots has a column named items.sku. Here it is code in the file and the element field is lst.sku, so no names clash
        assertNotSupportedYet(
            withRenames(analyze("FROM ds_dots | NESTED_EXPAND items | KEEP items.sku"), Map.of("items", "lst", "items.sku", "code"))
        );
    }

    /**
     * A list column whose name in the file is another column's name in the query is not refused for it. The scan finds the
     * list by its name in the file, where id is code, so no names clash.
     */
    public void testListColumnNamedInTheFileLikeAnotherColumn() {
        assertNotSupportedYet(withRenames(analyze("FROM ds | NESTED_EXPAND items | KEEP items.sku"), Map.of("items", "id", "id", "code")));
    }

    /** The second expansion is named as the query names it, after a rename. */
    public void testTwoColumnsAfterARename() {
        assertRefused(
            analyze("FROM ds | NESTED_EXPAND items | RENAME events AS e | NESTED_EXPAND e"),
            "a query can expand one column of a dataset, not both [items] and [e]"
        );
    }

    /**
     * The refusal does not stop the other checks after optimization, so this query lists two problems. Each command keeps
     * the first problem found for it, and the expansion's is the unbounded sort before it, so the refusal is not listed.
     */
    public void testOtherProblemsAreListedToo() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> coordinatorOptimize(analyze("FROM ds | SORT id | NESTED_EXPAND items | WHERE items.qty > 1 | LIMIT 10"))
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "Found 2 problems\n"
                    + "line 1:11: Unbounded SORT not supported yet [SORT id] please add a LIMIT\n"
                    + "line 1:21: NESTED_EXPAND [NESTED_EXPAND items] cannot yet have an unbounded SORT [SORT id] before it: "
                    + "either move the SORT after it, or add a LIMIT after the SORT"
            )
        );
    }

    /** A plan whose subquery results were put in place is checked again by the same verifier, which refuses it too. */
    public void testRefusedAfterSubqueryResultsArePutInPlace() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> LogicalPlanOptimizer.optimizePostSubstitution(analyze("FROM ds | NESTED_EXPAND items"), logicalOptimizerCtx)
        );
        assertThat(e.getMessage(), containsString("NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]"));
    }

    private void assertNotSupportedYet(String query) {
        assertNotSupportedYet(analyze(query));
    }

    private void assertNotSupportedYet(LogicalPlan analyzed) {
        VerificationException e = expectThrows(VerificationException.class, () -> coordinatorOptimize(analyzed));
        assertThat(analyzed.toString(), e.getMessage(), containsString("NESTED_EXPAND is not supported on a dataset yet"));
        assertThat(analyzed.toString(), e.getMessage(), not(containsString("cannot")));
    }

    /** Asserts the query is refused with {@code message}, and returns the whole error message. */
    private String assertRefused(LogicalPlan analyzed, String message) {
        VerificationException e = expectThrows(VerificationException.class, () -> coordinatorOptimize(analyzed));
        assertThat(e.getMessage(), containsString(message));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        return e.getMessage();
    }

    private LogicalPlan coordinatorOptimize(LogicalPlan analyzed) {
        return logicalOptimizer.optimize(analyzed);
    }

    private LogicalPlan analyze(String query) {
        TransportVersion version = minimumVersion.supports(NestedExpand.VERSION) ? minimumVersion : NestedExpand.VERSION;
        return AnalyzerNestedExpandDatasetTests.analyze(query, version);
    }
}
