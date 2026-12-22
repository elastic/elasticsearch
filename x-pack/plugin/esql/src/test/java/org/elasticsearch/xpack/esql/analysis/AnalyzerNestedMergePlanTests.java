/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.Random;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.field;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.index;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.resolution;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} after a command that merges branches, {@code FORK} or a subquery, read each
 * branch's own nested documents, so they apply inside every branch. The indices are the ones {@link AnalyzerNestedExpandTests}
 * describes.
 */
public class AnalyzerNestedMergePlanTests extends AnalyzerTestCase {
    public AnalyzerNestedMergePlanTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testExpandAfterFork() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP id, items.sku, _fork"
        );
        assertThat(expands(plan), hasSize(2));
        assertThat(names(plan.output()), contains("id", "items.sku", "_fork"));
    }

    public void testExpandAfterSubqueries() {
        for (String source : List.of("(FROM ne), (FROM ne)", "ne, (FROM ne)", "(FROM ne | WHERE id == \"1\"), (FROM ne)")) {
            LogicalPlan plan = nestedAnalyzer().statement("FROM " + source + " | NESTED_EXPAND items | KEEP id, items.sku");
            assertThat(source, expands(plan), hasSize(2));
            assertThat(source, names(plan.output()), contains("id", "items.sku"));
        }
    }

    public void testExpandAfterAForkReadsThroughAnAlias() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | EVAL o = items | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND o | KEEP id, o.sku"
        );
        assertThat(expands(plan), hasSize(2));
        assertThat(names(plan.output()), contains("id", "o.sku"));
    }

    public void testAnyAfterFork() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE NESTED_ANY(items.qty > 1) | KEEP id, _fork"
        );
        assertThat(predicates(plan), hasSize(2));
        assertThat(names(plan.output()), contains("id", "_fork"));
    }

    public void testAnyAfterSubqueries() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM (FROM ne), (FROM ne) | WHERE NESTED_ANY(items, items.qty > 1) | KEEP id");
        assertThat(predicates(plan), hasSize(2));
    }

    public void testAnyInEvalAfterFork() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL hit = NESTED_ANY(items.qty > 1) | KEEP id, hit"
        );
        assertThat(predicates(plan), hasSize(2));
        assertThat(names(plan.output()), hasItems("id", "hit"));
    }

    public void testExpandAfterAViewAndASubquery() {
        LogicalPlan plan = nestedAnalyzer().addView("v", "FROM ne | WHERE id == \"1\"")
            .statement("FROM v, (FROM ne) | NESTED_EXPAND items | KEEP id, items.sku");
        assertThat(expands(plan), hasSize(2));
    }

    public void testExpandInsideEveryBranchStillWorks() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM (FROM ne | NESTED_EXPAND items), (FROM ne | NESTED_EXPAND items) | KEEP id, items.sku"
        );
        assertThat(expands(plan), hasSize(2));
    }

    public void testNoMergePlanIsUntouched() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | NESTED_EXPAND items | KEEP id, items.sku");
        assertThat(expands(plan), hasSize(1));
        assertThat(plan.anyMatch(MergePlan.class::isInstance), is(false));
    }

    public void testFilterKeepsTheConjunctsThatAreNotNestedAfterTheMerge() {
        LogicalPlan plan = withColumnOnlyInOneBranch().statement(
            "FROM (FROM ne_x), (FROM ne) | WHERE x > 1 AND NESTED_ANY(items.qty > 1) | KEEP id"
        );
        assertThat(predicates(plan), hasSize(2));
        assertThat(plan.anyMatch(MergePlan.class::isInstance), is(true));
    }

    public void testEvalKeepsTheFieldsThatAreNotNestedAfterTheMerge() {
        LogicalPlan plan = withColumnOnlyInOneBranch().statement(
            "FROM (FROM ne_x), (FROM ne) | EVAL hit = NESTED_ANY(items.qty > 1), y = x + 1 | KEEP id, hit, y"
        );
        assertThat(predicates(plan), hasSize(2));
        assertThat(names(plan.output()), contains("id", "hit", "y"));
    }

    public void testEvalReadingTheNestedFieldMovesWholeIntoEveryBranch() {
        LogicalPlan plan = withColumnOnlyInOneBranch().statement(
            "FROM (FROM ne_x), (FROM ne_x) | EVAL hit = NESTED_ANY(items.qty > 1), y = hit | KEEP id, hit, y"
        );
        assertThat(predicates(plan), hasSize(2));
        assertThat(names(plan.output()), contains("id", "hit", "y"));
    }

    public void testADependentFieldThatReadsAColumnOfOneBranchStaysAfterTheMerge() {
        LogicalPlan plan = withColumnOnlyInOneBranch().statement(
            "FROM (FROM ne_x), (FROM ne) | EVAL hit = NESTED_ANY(items.qty > 1), y = hit AND x > 0 | KEEP id, hit, y"
        );
        assertThat(predicates(plan), hasSize(2));
        assertThat(names(plan.output()), contains("id", "hit", "y"));
    }

    public void testACommandBetweenTheMergeAndAnEvalThatReadsTheNameTheEvalAssignsStillSeesTheEarlierValue() {
        for (String between : List.of("WHERE hit == false", "EVAL k = hit")) {
            LogicalPlan plan = nestedAnalyzer().statement(
                "FROM ne | FORK (EVAL hit = false) (EVAL hit = false) | "
                    + between
                    + " | EVAL hit = NESTED_ANY(items.qty > 1) | KEEP id, hit"
            );
            assertThat(between, predicates(plan), hasSize(2));
            assertThat(between, names(plan.output()), contains("id", "hit"));
        }
    }

    public void testAnyReadsTheAliasAnEarlierFieldOfTheSameEvalDefinesAfterAMerge() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") " + "| EVAL o = items, hit = NESTED_ANY(o, o.qty > 1) | KEEP id, hit",
            "FROM ne | EVAL o = events | FORK (WHERE id == \"1\") (WHERE id == \"2\") "
                + "| EVAL o = items, hit = NESTED_ANY(o, o.qty > 1) | KEEP id, hit"
        )) {
            LogicalPlan plan = nestedAnalyzer().statement(query);
            assertThat(query, predicates(plan).stream().map(NestedPredicate::path).toList(), contains("items", "items"));
            assertThat(query, names(plan.output()), contains("id", "hit"));
        }
    }

    public void testAnyAfterAMergeKeepsTheAliasItReadsAndTheFieldsThatReadTheAnswer() {
        LogicalPlan plan = withColumnOnlyInOneBranch().statement(
            "FROM (FROM ne_x), (FROM ne) | EVAL o = items, hit = NESTED_ANY(o, o.qty > 1), y = hit AND x > 0, z = x + 1 "
                + "| KEEP id, hit, y, z"
        );
        assertThat(predicates(plan).stream().map(NestedPredicate::path).toList(), contains("items", "items"));
        assertThat(names(plan.output()), contains("id", "hit", "y", "z"));
    }

    public void testAFilterBeforeAnEvalThatAssignsAnAliasStillReadsTheEarlierColumn() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE id == \"1\" "
                + "| EVAL id = items, hit = NESTED_ANY(id, id.qty > 1) | KEEP hit"
        );
        assertThat(predicates(plan).stream().map(NestedPredicate::path).toList(), contains("items", "items"));
        assertThat(names(plan.output()), contains("hit"));
    }

    public void testEachPredicateOfOneEvalReadsTheAliasThatIsInForceAtIt() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") "
                + "| EVAL o = items, p = NESTED_ANY(o.qty > 1), o = events, q = NESTED_ANY(o.start > 20), both = p AND q "
                + "| KEEP id, both"
        );
        assertThat(predicates(plan).stream().map(NestedPredicate::path).toList(), containsInAnyOrder("items", "items", "events", "events"));
        assertThat(names(plan.output()), contains("id", "both"));
    }

    public void testDottedAliasesOfOneEvalResolveByTheLongestPrefixAfterAMerge() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") "
                + "| EVAL a.b = events, a = items, hit = NESTED_ANY(a.b.start > 20) | KEEP id, hit"
        );
        assertThat(predicates(plan).stream().map(NestedPredicate::path).toList(), contains("events", "events"));
    }

    public void testNestedCommandsReadAnAliasThatACommandBetweenThemAndTheMergeDefines() {
        String fork = "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | ";
        LogicalPlan any = nestedAnalyzer().statement(fork + "EVAL o = items | WHERE NESTED_ANY(o, o.qty > 1) | KEEP id");
        assertThat(predicates(any).stream().map(NestedPredicate::path).toList(), contains("items", "items"));
        LogicalPlan anyInEval = nestedAnalyzer().statement(fork + "EVAL o = items | EVAL hit = NESTED_ANY(o, o.qty > 1) | KEEP id, hit");
        assertThat(predicates(anyInEval).stream().map(NestedPredicate::path).toList(), contains("items", "items"));
        LogicalPlan expand = nestedAnalyzer().statement(fork + "EVAL o = items | NESTED_EXPAND o | KEEP id, o.sku");
        assertThat(expands(expand).stream().map(NestedExpand::path).toList(), contains("items", "items"));
        assertThat(names(expand.output()), contains("id", "o.sku"));
    }

    public void testAnExpansionIsNotMovedBelowACommandThatReadsOrDefinesItsColumns() {
        for (String query : List.of(
            "FROM (FROM ne), (FROM ne) | EVAL o = items | WHERE o.qty > 1 | NESTED_EXPAND o | KEEP id",
            "FROM (FROM ne), (FROM ne) | EVAL o = items, x = o.qty | NESTED_EXPAND o | KEEP id, x"
        )) {
            nestedAnalyzer().error(query, containsString("Unknown column [o.qty]"));
        }
        for (String query : List.of(
            "FROM (FROM ne), (FROM ne) | EVAL o = items, o.qty = 5 | NESTED_EXPAND o | KEEP id, o.qty",
            "FROM (FROM ne), (FROM ne) | EVAL o = items | EVAL o.qty = 5 | NESTED_EXPAND o | KEEP id, o.qty"
        )) {
            nestedAnalyzer().error(query, containsString("NESTED_EXPAND requires a mapped nested field, not [o]"));
        }
    }

    public void testAnAssignmentOfTheSameEvalThatReplacesACollectionIsSeenAfterAMerge() {
        for (String merge : List.of("FROM (FROM ne), (FROM ne) | ", "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | ")) {
            nestedAnalyzer().error(
                merge + "EVAL items = 1, h = NESTED_ANY(items, items.qty > 1)",
                containsString("NESTED_ANY cannot use [items]: a column of that name replaces it here")
            );
            nestedAnalyzer().error(merge + "EVAL items = 1, h = NESTED_ANY(items.qty > 1)", containsString("Unknown column [items.qty]"));
        }
        nestedAnalyzer().error(
            "FROM (FROM ne | EVAL o = items), (FROM ne | EVAL o = items) | EVAL o = items, o = 1, h = NESTED_ANY(o, o.qty > 1)",
            containsString("Unknown column [o.qty]")
        );
    }

    public void testANestedCommandAfterOneWhoseCallBecameAHelperStillMovesIntoTheBranches() {
        LogicalPlan any = nestedAnalyzer().statement(
            "FROM (FROM ne), (FROM ne) | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 1) "
                + "| WHERE NESTED_ANY(events, events.start > 1) | KEEP id"
        );
        assertThat(predicates(any).stream().map(NestedPredicate::path).toList(), containsInAnyOrder("items", "items", "events", "events"));
        LogicalPlan expand = nestedAnalyzer().statement(
            "FROM (FROM ne), (FROM ne) | WHERE NESTED_ANY(items, items.qty > 1) OR id == \"1\" | NESTED_EXPAND events | KEEP id"
        );
        assertThat(expands(expand).stream().map(NestedExpand::path).toList(), contains("events", "events"));
    }

    public void testFilterWithOnlyNestedConjunctsMovesCompletely() {
        LogicalPlan plan = withColumnOnlyInOneBranch().statement(
            "FROM (FROM ne_x), (FROM ne) | WHERE NESTED_ANY(items.qty > 1) AND NESTED_ANY(items.qty < 9) | KEEP id"
        );
        assertThat(predicates(plan), hasSize(4));
        assertThat(helperColumns(plan), is(empty()));
    }

    public void testExpandAfterAFilterAfterAMerge() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM (FROM ne), (FROM ne) | WHERE id != \"x\" | NESTED_EXPAND items | KEEP id, items.sku"
        );
        assertThat(expands(plan), hasSize(2));
        assertThat(names(plan.output()), contains("id", "items.sku"));
    }

    public void testExpandAfterAnEvalAfterAMerge() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM (FROM ne), (FROM ne) | EVAL z = 1 | NESTED_EXPAND items | KEEP id, z, items.sku"
        );
        assertThat(expands(plan), hasSize(2));
        assertThat(names(plan.output()), contains("id", "z", "items.sku"));
    }

    public void testAnyAfterAFilterAfterAFork() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE id != \"x\" | WHERE NESTED_ANY(items.qty > 1) | KEEP id"
        );
        assertThat(predicates(plan), hasSize(2));
    }

    public void testExpandReachesAMergeInsideASubqueryBehindAFilter() {
        for (String source : List.of(
            "(FROM (FROM ne), (FROM ne) | WHERE id != \"x\"), (FROM ne)",
            "(FROM (FROM ne), (FROM ne) | EVAL z = 1), (FROM ne)",
            "(FROM (FROM ne), (FROM ne) | WHERE id != \"x\" | EVAL z = 1), (FROM ne)"
        )) {
            LogicalPlan plan = nestedAnalyzer().statement("FROM " + source + " | NESTED_EXPAND items | KEEP id, items.sku");
            assertThat(source, expands(plan), hasSize(3));
            assertThat(source, names(plan.output()), contains("id", "items.sku"));
        }
    }

    public void testAnyReachesAMergeInsideASubqueryBehindAFilter() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM (FROM (FROM ne), (FROM ne) | WHERE id != \"x\"), (FROM ne) | WHERE NESTED_ANY(items, items.qty > 1) | KEEP id"
        );
        assertThat(predicates(plan), hasSize(3));
    }

    public void testAMovedEvalIsNotOverriddenByAnEarlierEvalOfTheSameName() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL hit = 1 | EVAL hit = NESTED_ANY(items.qty > 1) | KEEP id, hit"
        );
        assertThat(names(plan.output()), contains("id", "hit"));
        assertThat(predicates(plan), hasSize(2));
        Attribute hit = plan.output().get(1);
        List<Alias> producers = new ArrayList<>();
        plan.forEachExpressionDown(Alias.class, alias -> {
            if (alias.id().equals(hit.id())) {
                producers.add(alias);
            }
        });
        assertThat(producers, hasSize(1));
        assertThat(producers.getFirst().child() instanceof Literal, is(false));
    }

    public void testAConditionMixingNestedAnyWithAColumnOfOneBranchKeepsTheColumnAfterTheMerge() {
        for (String condition : List.of("x > 1 OR NESTED_ANY(items.qty > 1)", "NOT (x > 1 AND NESTED_ANY(items.qty > 1))")) {
            LogicalPlan plan = withColumnOnlyInOneBranch().statement("FROM (FROM ne_x), (FROM ne) | WHERE " + condition + " | KEEP id");
            assertThat(condition, predicates(plan), hasSize(2));
            assertThat(condition, names(plan.output()), contains("id"));
        }
    }

    public void testAnEvalFieldMixingNestedAnyWithAColumnOfOneBranchKeepsTheColumnAfterTheMerge() {
        LogicalPlan plan = withColumnOnlyInOneBranch().statement(
            "FROM (FROM ne_x), (FROM ne) | EVAL hit = x > 1 OR NESTED_ANY(items.qty > 1) | KEEP id, hit"
        );
        assertThat(predicates(plan), hasSize(2));
        assertThat(names(plan.output()), contains("id", "hit"));
    }

    public void testTheValueOfAMixedConditionLeavesNoHelperColumn() {
        LogicalPlan plan = withColumnOnlyInOneBranch().statement("FROM (FROM ne_x), (FROM ne) | WHERE x > 1 OR NESTED_ANY(items.qty > 1)");
        assertThat(names(plan.output()), everyItem(not(startsWith("$$"))));
    }

    public void testANegatedNestedAnyMovesWhole() {
        LogicalPlan plan = withColumnOnlyInOneBranch().statement(
            "FROM (FROM ne_x), (FROM ne) | WHERE NOT NESTED_ANY(items.qty > 1) | KEEP id"
        );
        assertThat(predicates(plan), hasSize(2));
        assertThat(helperColumns(plan), is(empty()));
        assertThat(names(plan.output()), contains("id"));
    }

    public void testFilterOnAChildColumnBeforeTheExpandIsRejectedAsWithoutAMerge() {
        nestedAnalyzer().error(
            "FROM (FROM ne), (FROM ne) | WHERE items.qty > 1 | NESTED_EXPAND items | KEEP id",
            containsString("Unknown column [items.qty]")
        );
    }

    public void testEvalOfAChildColumnBeforeTheExpandIsRejectedAsWithoutAMerge() {
        nestedAnalyzer().error(
            "FROM (FROM ne), (FROM ne) | EVAL z = items.qty | NESTED_EXPAND items | KEEP id",
            containsString("Unknown column [items.qty]")
        );
    }

    public void testExpandAfterACommandThatDoesNotMoveIsRejectedWithAHint() {
        for (String command : List.of("SORT id", "LIMIT 5")) {
            nestedAnalyzer().error(
                "FROM (FROM ne), (FROM ne) | " + command + " | NESTED_EXPAND items | KEEP id",
                containsString("NESTED_EXPAND has to follow it directly, with only WHERE or EVAL commands in between")
            );
        }
    }

    public void testAnExpansionAfterAMergeReadsItsAliasWhileACommandBetweenReadsTheColumnTheAliasReplaces() {
        String fork = "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | ";
        for (String between : List.of(
            "EVAL saved = id | EVAL id = items | NESTED_EXPAND id",
            "EVAL saved = id, id = items | NESTED_EXPAND id",
            "WHERE id == \"1\" | EVAL saved = id | EVAL id = items | NESTED_EXPAND id",
            "EVAL saved = id | EVAL id = items | EVAL o = id | NESTED_EXPAND o"
        )) {
            String expanded = between.endsWith("o") ? "o.sku" : "id.sku";
            LogicalPlan plan = nestedAnalyzer().statement(fork + between + " | KEEP saved, " + expanded);
            assertThat(between, expands(plan).stream().map(NestedExpand::path).toList(), contains("items", "items"));
            assertThat(between, names(plan.output()), contains("saved", expanded));
            assertThat(between, plan.output().getFirst().dataType(), is(DataType.KEYWORD));
        }
    }

    public void testWithoutAMergeAnEarlierEvalReadsTheColumnThatAnExpandedAliasReplaces() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | EVAL saved = id | EVAL id = items | NESTED_EXPAND id | KEEP saved, id.sku"
        );
        assertThat(names(plan.output()), contains("saved", "id.sku"));
        assertThat(plan.output().getFirst().dataType(), is(DataType.KEYWORD));
    }

    public void testAMemberOfTheCollectionWinsOverAnOrdinaryColumnOfItsNameAfterAMerge() {
        for (String value : List.of("100", "id")) {
            for (String any : List.of("NESTED_ANY(items, items.qty > 4)", "NESTED_ANY(items.qty > 4)")) {
                String query = "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL items.qty = "
                    + value
                    + " | WHERE "
                    + any
                    + " | KEEP id";
                LogicalPlan plan = nestedAnalyzer().statement(query);
                assertThat(query, predicates(plan).stream().map(NestedPredicate::path).toList(), contains("items", "items"));
                assertThat(query, names(plan.output()), contains("id"));
            }
        }
    }

    public void testTwoPredicatesReadingTheSameAliasAfterAMerge() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL o = items | WHERE NESTED_ANY(o.qty > 1) "
                + "| WHERE NESTED_ANY(o.qty < 4) | KEEP id"
        );
        assertThat(predicates(plan).stream().map(NestedPredicate::path).toList(), contains("items", "items", "items", "items"));
        assertThat(names(plan.output()), contains("id"));
    }

    public void testACollectionAndAValueOfTheSameNameAreATypeConflictAtAMerge() {
        String query = "FROM (FROM ne | WHERE NESTED_ANY(items.qty > 0) | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL o = items "
            + "| KEEP id, o), (FROM ne | EVAL o = 1 | KEEP id, o) | KEEP id, o";
        LogicalPlan plan = nestedAnalyzer().statement(query);
        assertThat(names(plan.output()), contains("id", "o"));
        assertThat(plan.output().get(1).dataType(), is(DataType.UNSUPPORTED));
        nestedAnalyzer().error(
            query + " | WHERE o > 1",
            containsString("Column [o] has conflicting data types in subqueries: [unsupported, integer]")
        );
        nestedAnalyzer().error(
            "FROM ne | FORK (EVAL o = items) (EVAL o = 1) | NESTED_EXPAND o | KEEP id",
            containsString("Column [o] has conflicting data types in FORK branches: [NESTED] and [INTEGER]")
        );
        nestedAnalyzer().error(
            "FROM ne | FORK (WHERE id == \"1\" | EVAL o = items) (WHERE id == \"3\" | EVAL o = 1) "
                + "| EVAL big = NESTED_ANY(items.qty > 1) | KEEP id, o, big, _fork",
            containsString("Column [o] has conflicting data types in FORK branches: [NESTED] and [INTEGER]")
        );
    }

    public void testAnErrorAfterAMergeNamesTheColumnsAsTheQueryWritesThem() {
        String query = "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL o = id | WHERE NESTED_ANY(o, o.qty > 1) | KEEP id";
        nestedAnalyzer().error(query, allOf(containsString("Unknown column [o.qty]"), not(containsString("$$"))));
    }

    public void testAColumnOfTheSameEvalNamedLikeAFieldOfTheCollectionIsNotReadByTheCall() {
        LogicalPlan plan = withColumnOnlyInOneBranch().statement(
            "FROM (FROM ne_x), (FROM ne) | EVAL items.qty = x + 1, hit = NESTED_ANY(items.qty > 1) | KEEP id, hit, items.qty"
        );
        assertThat(predicates(plan).stream().map(NestedPredicate::path).toList(), contains("items", "items"));
        assertThat(names(plan.output()), contains("id", "hit", "items.qty"));
        assertThat(plan.output().get(2).dataType(), is(DataType.LONG));
    }

    public void testAColumnNamedLikeAnObjectOfTheCollectionDoesNotStopTheCallFromMoving() {
        for (String query : List.of(
            "FROM ne_obj | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL items.attrs = 100 "
                + "| WHERE NESTED_ANY(items, items.attrs.color == \"red\") | KEEP id",
            "FROM ne_obj | EVAL items.attrs = 100 | FORK (WHERE id == \"1\") (WHERE id == \"2\") "
                + "| WHERE NESTED_ANY(items, items.attrs.color == \"red\") | KEEP id",
            "FROM ne_obj | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL items.attrs = 100, "
                + "hit = NESTED_ANY(items, items.attrs.color == \"red\") | KEEP id, hit"
        )) {
            LogicalPlan plan = withAnObjectUnderTheCollection().statement(query);
            assertThat(query, predicates(plan).stream().map(NestedPredicate::path).toList(), contains("items", "items"));
        }
    }

    public void testAnExplicitCollectionIsTheColumnOfExactlyThatName() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | EVAL a.b = events | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL a = items "
                + "| WHERE NESTED_ANY(a.b, a.b.start > 20) | KEEP id"
        );
        assertThat(predicates(plan).stream().map(NestedPredicate::path).toList(), contains("events", "events"));
    }

    public void testAnEvalWithNestedAnyAfterAMergeKeepsTheOrderOfItsColumns() {
        for (String tail : List.of(
            "EVAL marker = 1, hit = NESTED_ANY(items.qty > 4)",
            "EVAL marker = 1 | EVAL hit = NESTED_ANY(items.qty > 4), after = 2",
            "EVAL o = items, marker = 1, hit = NESTED_ANY(o, o.qty > 4)"
        )) {
            List<String> withoutMerge = names(nestedAnalyzer().statement("FROM ne | " + tail).output());
            List<String> afterFork = names(
                nestedAnalyzer().statement("FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | " + tail).output()
            ).stream().filter(name -> name.equals("_fork") == false).toList();
            assertThat(tail, afterFork, equalTo(withoutMerge));
        }
    }

    public void testTheOriginalNameOfARenamedOrDroppedCollectionIsNoColumnAfterAMerge() {
        for (String query : List.of(
            "FROM ne | RENAME items AS i | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP id",
            "FROM ne | DROP items | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items",
            "FROM (FROM ne | DROP items), (FROM ne | RENAME items AS i) | NESTED_EXPAND items"
        )) {
            nestedAnalyzer().error(query, containsString("NESTED_EXPAND requires a mapped nested field, not [items]"));
        }
    }

    public void testEachBranchReadsTheNestedFieldsAsItsOwnIndexMapsThem() {
        LogicalPlan plan = withAnIntegerQuantity().statement("FROM (FROM ne), (FROM ne_int) | WHERE NESTED_ANY(items.qty > 1) | KEEP id");
        List<DataType> types = predicates(plan).stream().map(predicate -> predicate.inputs().getFirst().dataType()).toList();
        assertThat(types, containsInAnyOrder(DataType.LONG, DataType.INTEGER));
    }

    public void testEachBranchReadsTheCollectionItsOwnColumnIs() {
        for (String query : List.of(
            "FROM (FROM ne_two_qty | EVAL o = items), (FROM ne_two_qty | EVAL o = events) | WHERE NESTED_ANY(o.qty > 1) | KEEP id",
            "FROM (FROM ne_two_qty | EVAL o = items), (FROM ne_two_qty | EVAL o = events) | EVAL h = NESTED_ANY(o.qty > 1) | KEEP id, h"
        )) {
            List<String> paths = predicates(withTwoCollectionsOfOneShape().statement(query)).stream().map(NestedPredicate::path).toList();
            assertThat(query, paths, containsInAnyOrder("items", "events"));
        }
    }

    /**
     * An expansion makes a row for each nested object of the row it reads, so moving it below an {@code EVAL} would compute the
     * {@code EVAL} once per nested object rather than once per row. No function a query can name gives a different value on each
     * evaluation, so the test puts the internal {@link Random} in the {@code EVAL} of a parsed query.
     */
    public void testAnExpansionIsNotMovedBelowAValueThatDiffersOnEachEvaluation() {
        LogicalPlan parsed = TEST_PARSER.parseQuery(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL r = 10 | NESTED_EXPAND items | KEEP id, r, items.sku"
        );
        LogicalPlan random = parsed.transformUp(
            Eval.class,
            eval -> eval.fields().getFirst().name().equals("r")
                ? eval.transformExpressionsOnlyUp(Literal.class, bound -> new Random(bound.source(), bound))
                : eval
        );
        VerificationException e = expectThrows(VerificationException.class, () -> nestedAnalyzer().buildAnalyzer().analyze(random));
        assertThat(e.getMessage(), containsString("NESTED_EXPAND cannot follow [EVAL r = 10] after a FORK or a subquery"));
    }

    public void testACallAfterAMergeReadsOneCollectionColumn() {
        withTwoCollectionsOfOneShape().error(
            "FROM (FROM ne_two_qty | EVAL o = items), (FROM ne_two_qty | EVAL o = events) | WHERE NESTED_ANY(o.qty > 1 AND items.qty > 2)",
            containsString("NESTED_ANY after a FORK or a subquery reads one collection column, not [o] and [items]")
        );
    }

    public void testABranchWithoutTheCollectionIsAnErrorAlsoForACallThatReadsNoField() {
        nestedAnalyzer().error(
            "FROM (FROM ne | KEEP id, items), (FROM ne | KEEP id) | WHERE NESTED_ANY(items, true) | KEEP id",
            containsString("Unknown column [items]")
        );
    }

    public void testABranchWithoutAFieldThatNestedAnyReadsIsAnError() {
        withColumnOnlyInOneBranch().error(
            "FROM (FROM ne), (FROM ne_x) | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id",
            containsString("Unknown column [items.sku]")
        );
    }

    public void testAnExpansionAfterAMergeKeepsTheOrderOfItsColumns() {
        for (String tail : List.of(
            "NESTED_EXPAND items",
            "EVAL z = 1 | NESTED_EXPAND items",
            "WHERE id != \"x\" | EVAL z = 1, w = 2 | NESTED_EXPAND items",
            "EVAL o = items, z = 1 | NESTED_EXPAND o"
        )) {
            List<String> withoutMerge = names(nestedAnalyzer().statement("FROM ne | " + tail).output());
            List<String> afterFork = names(
                nestedAnalyzer().statement("FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | " + tail).output()
            ).stream().filter(name -> name.equals("_fork") == false).toList();
            assertThat(tail, afterFork, equalTo(withoutMerge));
        }
    }

    public void testADottedNameUnderACopyReadsTheSameAfterAMergeAsWithout() {
        for (String tail : List.of(
            "EVAL o = items, o.attrs = 100 | WHERE NESTED_ANY(o.attrs.color == \"red\") | KEEP id",
            "EVAL o = items | EVAL o.attrs = 100 | WHERE NESTED_ANY(o.attrs.color == \"red\") | KEEP id",
            "EVAL o = items, o.attrs = 100, hit = NESTED_ANY(o.attrs.color == \"red\") | KEEP id, hit"
        )) {
            assertThat(
                tail,
                outcome(withAnObjectUnderTheCollection(), "FROM ne_obj | FORK (WHERE id == \"1\") (WHERE id == \"2\") | " + tail),
                equalTo(outcome(withAnObjectUnderTheCollection(), "FROM ne_obj | " + tail))
            );
        }
    }

    public void testAnyAfterACommandThatDoesNotMoveIsRejectedWithAHint() {
        for (String command : List.of("SORT id", "LIMIT 5", "KEEP id, items")) {
            nestedAnalyzer().error(
                "FROM (FROM ne), (FROM ne) | " + command + " | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
                containsString("NESTED_ANY has to follow it directly, with only WHERE or EVAL commands in between")
            );
        }
    }

    /**
     * What analyzing {@code query} gives: the distinct paths its {@code NESTED_ANY} calls read, or the error without the position.
     */
    private static String outcome(TestAnalyzer analyzer, String query) {
        try {
            return predicates(analyzer.statement(query)).stream().map(NestedPredicate::path).distinct().toList().toString();
        } catch (VerificationException e) {
            return e.getMessage().replaceAll("line \\d+:\\d+: ", "");
        }
    }

    private TestAnalyzer withAnIntegerQuantity() {
        return nestedAnalyzer().addIndex(
            "ne_int",
            resolution(
                "ne_int",
                index("ne_int", IndexMode.STANDARD, field("id", "keyword"), field("items", "nested"), field("items.qty", "integer"))
            )
        );
    }

    private TestAnalyzer withAnObjectUnderTheCollection() {
        return nestedAnalyzer().addIndex(
            "ne_obj",
            resolution(
                "ne_obj",
                index(
                    "ne_obj",
                    IndexMode.STANDARD,
                    field("id", "keyword"),
                    field("items", "nested"),
                    field("items.qty", "long"),
                    field("items.attrs", "object"),
                    field("items.attrs.color", "keyword")
                )
            )
        );
    }

    private TestAnalyzer withTwoCollectionsOfOneShape() {
        return nestedAnalyzer().addIndex(
            "ne_two_qty",
            resolution(
                "ne_two_qty",
                index(
                    "ne_two_qty",
                    IndexMode.STANDARD,
                    field("id", "keyword"),
                    field("items", "nested"),
                    field("items.qty", "long"),
                    field("events", "nested"),
                    field("events.qty", "long")
                )
            )
        );
    }

    private TestAnalyzer withColumnOnlyInOneBranch() {
        return nestedAnalyzer().addIndex(
            "ne_x",
            resolution(
                "ne_x",
                index(
                    "ne_x",
                    IndexMode.STANDARD,
                    field("id", "keyword"),
                    field("x", "long"),
                    field("items", "nested"),
                    field("items.qty", "long")
                )
            )
        );
    }

    private TestAnalyzer nestedAnalyzer() {
        return AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersionAtLeast(DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE));
    }

    private static List<NestedExpand> expands(LogicalPlan plan) {
        List<NestedExpand> found = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, found::add);
        return found;
    }

    private static List<NestedPredicate> predicates(LogicalPlan plan) {
        List<NestedPredicate> found = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, found::add);
        return found;
    }

    /** The columns that compute a call of {@code NESTED_ANY} in the branches of a merge, for the command that reads it after. */
    private static List<Alias> helperColumns(LogicalPlan plan) {
        List<Alias> found = new ArrayList<>();
        plan.forEachDown(
            Eval.class,
            eval -> eval.fields().stream().filter(field -> field.child() instanceof NestedPredicate).forEach(found::add)
        );
        return found;
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }
}
