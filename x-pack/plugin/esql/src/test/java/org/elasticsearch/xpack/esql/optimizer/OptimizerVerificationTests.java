/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.aggregation.CountDistinctExactDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.core.enrich.EnrichPolicy;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinctExact;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLike;
import org.elasticsearch.xpack.esql.expression.function.vector.Knn;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TopNPreFilter;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

import static org.elasticsearch.xpack.core.enrich.EnrichPolicy.MATCH_TYPE;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.assumeHighlightImplicitQueryAndFieldsEnabled;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.logicalOptimizerContext;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.singleValue;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.INLINE_STATS;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerExternalTests.S3_PATH;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerExternalTests.externalCommand;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

public class OptimizerVerificationTests extends AbstractLogicalPlanOptimizerTests {

    public OptimizerVerificationTests(VersionMode versionMode) {
        super(versionMode);
    }

    /**
     * A cast to keyword (`::keyword`) produces a foldable string pattern. {@code 12::keyword} folds to the
     * literal {@code "12"}, which has no wildcards, so {@code ReplaceRegexMatch} rewrites it to an {@code Equals}.
     */
    public void testLikeCastToKeywordFoldsToEquals() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | where first_name like 12::keyword"));
        var filter = as(as(plan, Limit.class).child(), Filter.class);
        Equals equals = as(filter.condition(), Equals.class);
        assertEquals("12", BytesRefs.toString(as(equals.right(), Literal.class).value()));
    }

    /**
     * A pattern that folds to an invalid regex must raise a clear pattern error, not an internal failure.
     * {@code concat("(", ".*")} folds to {@code "(.*"} which is not a valid regex.
     */
    public void testRLikeInvalidRegexPatternReportsError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = defaultAnalyzer().query("from test | where first_name rlike concat(\"(\", \".*\")");
        var e = expectThrows(org.elasticsearch.xpack.esql.parser.ParsingException.class, () -> optimize(plan));
        assertThat(e.getMessage(), containsString("Invalid regex pattern for RLIKE [(.*]"));
    }

    /**
     * A cast of a field to keyword ({@code last_name::keyword}) is not foldable, so it is rejected at
     * post-optimization verification the same way a bare field reference is.
     */
    public void testLikeNonFoldableCastReportsError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name like last_name::keyword"));
        assertThat(err, containsString("[LIKE] pattern must be a constant"));
    }

    /**
     * DENSE_VECTOR is rewritten into a LIMIT surrogate by the optimizer; the error for a full text function placed
     * after it must name DENSE_VECTOR rather than an empty command, which happened when the surrogate had no source text.
     */
    public void testFullTextFunctionAfterDenseVectorNamesCommand() {
        // The command name is the first whitespace-delimited token, whatever whitespace separates it from its arguments.
        for (String separator : List.of(" ", "\t", "\n", " \t\n ")) {
            var err = error(
                fullTextAnalyzer().addAnalysisTestsInferenceResolution()
                    .minimumTransportVersion(TransportVersion.current())
                    .query(
                        "FROM test | DENSE_VECTOR"
                            + separator
                            + "emb = title WITH { \"inference_id\": \"text-embedding-inference-id\" } | WHERE MATCH(title, \"cat\")"
                    )
            );
            assertThat(err, containsString("[MATCH] function cannot be used after DENSE_VECTOR when it targets an indexed field"));
        }
    }

    /**
     * Whether a full-text function is a runtime search is not stable across planning phases. Here {@code name} is a
     * {@code ReferenceAttribute} when the plan is analyzed, so the positional check lets it past the LIMIT, but
     * {@code PushDownAndCombineFilters} then pushes the filter past the RENAME and substitutes the underlying
     * {@code FieldAttribute}, turning it back into an index-backed search that still sits above the LIMIT. The
     * post-optimization re-run has to catch what the post-analysis pass let through.
     */
    public void testRuntimeFullTextRejectedAfterLimitWhenRenamePushesDownToField() {
        var err = error(defaultAnalyzer().query("from test | limit 5 | rename first_name as name | where match(name, \"Meditation\")"));
        assertThat(err, containsString("[MATCH] function cannot be used after LIMIT"));
    }

    /**
     * A hybrid-search FORK: retrieve lexically in one branch, by a structured filter in the other, and merge. The
     * top-N in each branch is deliberate - it is a pipeline breaker, which is what stops
     * {@code PushDownFilterAndLimitIntoUnionAll} moving a following filter into the branches and leaves it searching the
     * merged column.
     */
    private static final String HYBRID_FORK = """
        FROM test
        | FORK (WHERE match(title, "fox") | SORT id | LIMIT 5)
               (WHERE category == 1       | SORT id | LIMIT 5)
        """;

    /**
     * A FORK output column merges the values of every branch, so it is no longer index-backed and a runtime search
     * analyzes it with the standard analyzer. Where the column comes from a mapped {@code text} field, that
     * substitution silently ignores the field's own analyzer, so it is rejected rather than answered wrongly.
     * <p>
     * Whether the substitution happens at all is decided by push-down: {@code PushDownFilterAndLimitIntoUnionAll} moves the
     * filter into the branches when at least one of them has no pipeline breaker, which restores an index-backed
     * search. The top-N in each branch of {@link #HYBRID_FORK} is what keeps the filter above the merge.
     */
    public void testRuntimeTextSearchRejectedAfterForkOnMappedTextField() {
        assertThat(
            error(fullTextAnalyzer().query(HYBRID_FORK + "| KEEP title | WHERE match(title, \"data\")")),
            containsString("[MATCH] function cannot search column [title] after FORK")
        );
        assertThat(
            error(fullTextAnalyzer().query(HYBRID_FORK + "| KEEP title | WHERE match_phrase(title, \"data\")")),
            containsString("[MATCH_PHRASE] function cannot search column [title] after FORK")
        );
        assertThat(
            error(fullTextAnalyzer().query(HYBRID_FORK + "| KEEP title | WHERE title : \"data\"")),
            containsString("[:] operator cannot search column [title] after FORK")
        );
    }

    public void testRuntimeTextSearchAfterForkPointsAtTheAnalyzerDeclaration() {
        var err = error(fullTextAnalyzer().query(HYBRID_FORK + "| KEEP title | WHERE match(title, \"data\")"));
        assertThat(err, containsString("merged column is not index-backed"));
        assertThat(err, containsString("[standard]"));
        // both ways out are named: searching the branches works whatever the field's type, declaring an analyzer
        // only makes sense for one that has one
        assertThat(err, containsString("Search [title] in the FORK branches instead"));
        assertThat(err, containsString("TO_TEXT(title, {\"analyzer\": ...})"));
    }

    public void testIndexBackedTextSearchStillAllowedAfterFork() {
        // the same two strategies without their top-N: no pipeline breaker, so the filter is pushed into the
        // branches and each one still searches the index
        optimize(fullTextAnalyzer().query("""
            FROM test
            | FORK (WHERE match(title, "fox"))
                   (WHERE category == 1)
            | KEEP title
            | WHERE match(title, "data")
            """));
    }

    public void testRuntimeKeywordSearchAllowedAfterFork() {
        // a keyword column is not analyzed, so there is no mapping analyzer for the merge to lose
        optimize(fullTextAnalyzer().query(HYBRID_FORK + "| KEEP tags | WHERE match(tags, \"data\")"));
    }

    /**
     * A FORK over a subquery union whose subqueries end in an unbounded SORT. The union gets an implicit LIMIT in each
     * subquery, and only then does the FORK decide whether it takes the filter. With the limits in place no branch can
     * accept a pipeline breaker, so the filter stays above the FORK and the keyword search runs on the merged column.
     * If the FORK decided before the limits were added, it would push the filter below them and reject the search as
     * coming after SORT and LIMIT.
     */
    public void testRuntimeKeywordSearchAllowedAfterForkOverUnionWithUnboundedSort() {
        optimize(fullTextAnalyzer().query("""
            FROM (FROM test | SORT id), (FROM test | SORT id)
            | FORK (WHERE id > 0) (WHERE id < 10)
            | WHERE match(tags, "data")
            """));
    }

    public void testRuntimeTextSearchAllowedAfterForkWithDeclaredValuesAnalyzer() {
        // TO_TEXT declares the values analyzer, so nothing is substituted silently. It is rejected on an
        // index-mapped field but allowed here, because after FORK the column is no longer index-mapped.
        optimize(
            fullTextAnalyzer().query(
                HYBRID_FORK + "| EVAL t = to_text(title, {\"analyzer\": \"whitespace\"}) " + "| WHERE match(t, \"data\")"
            )
        );
    }

    public void testRuntimeTextSearchAllowedAfterForkWhenNoBranchIsIndexBacked() {
        // indistinguishable from the rejected shape by type and declared analyzer - TEXT, none - so only the
        // absence of a mapped field behind either branch can tell them apart
        optimize(fullTextAnalyzer().query("""
            FROM test
            | FORK (WHERE match(title, "fox") | SORT id | LIMIT 5 | EVAL strategy = to_text("lexical"))
                   (WHERE category == 1     | SORT id | LIMIT 5 | EVAL strategy = to_text("filtered"))
            | WHERE match(strategy, "lexical")
            """));
    }

    public void testRuntimeTextSearchRejectedAfterForkThroughRename() {
        var err = error(fullTextAnalyzer().query("""
            FROM test
            | FORK (WHERE match(body, "fox") | SORT id | LIMIT 5 | RENAME title AS heading)
                   (WHERE category == 1      | SORT id | LIMIT 5 | RENAME title AS heading)
            | WHERE match(heading, "data")
            """));
        assertThat(err, containsString("[MATCH] function cannot search column [heading] after FORK"));
        // the merged column is [heading], but inside the branches the field is still called [title]
        assertThat(err, containsString("Search [title] in the FORK branches instead"));
        assertThat(err, containsString("TO_TEXT(heading, {\"analyzer\": ...})"));
    }

    public void testRuntimeTextSearchRejectedAfterForkWhenOnlyOneBranchIsIndexBacked() {
        // only the lexical branch supplies the mapped field; the other computes the column outright
        var err = error(fullTextAnalyzer().query("""
            FROM test
            | FORK (WHERE match(body, "fox") | SORT id | LIMIT 5)
                   (WHERE category == 1      | SORT id | LIMIT 5 | EVAL title = to_text("untitled"))
            | KEEP title
            | WHERE match(title, "data")
            """));
        assertThat(err, containsString("[MATCH] function cannot search column [title] after FORK"));
    }

    public void testRuntimeTextSearchRejectedAfterForkDespiteSearchAnalyzerOption() {
        // the MATCH analyzer option covers the query string only; the per-row values still fall back to standard
        var err = error(
            fullTextAnalyzer().query(HYBRID_FORK + "| KEEP title | WHERE match(title, \"data\", {\"analyzer\": \"whitespace\"})")
        );
        assertThat(err, containsString("[MATCH] function cannot search column [title] after FORK"));
    }

    public void testRuntimeTextSearchStillAllowedAfterMvExpand() {
        optimize(fullTextAnalyzer().query("FROM test | MV_EXPAND title | WHERE match(title, \"data\")"));
    }

    /**
     * A subquery union merges columns exactly as {@code FORK} does, but it does not share {@code FORK}'s exposure to
     * the analyzer substitution, because {@code PushDownFilterAndLimitIntoUnionAll} pushes the filter into every
     * branch unconditionally - the pipeline-breaker bail-out applies to a {@code FORK} only. Pushed
     * this far, the filter lands positioned after each branch's own {@code SORT ... | LIMIT ...} (folded into a
     * {@code TopN}), which is rejected for the same reason a plain, non-union query in that shape would be: an
     * index-backed search cannot run after a command that has already reduced or reordered the rows. That rejection
     * is itself the proof that no search here ever reaches a merged column: the filter is relocated into the
     * branch, not left merged above the union, before either of those two questions - position, then analyzer - is
     * even asked.
     */
    public void testRuntimeTextSearchAfterUnionAllReachesTheBranches() {
        var err = error(fullTextAnalyzer().query("""
            FROM (FROM test | WHERE category == 1 | SORT id | LIMIT 5),
                 (FROM test | WHERE category == 2 | SORT id | LIMIT 5)
            | WHERE match(title, "data")
            """));
        assertThat(err, containsString("[MATCH] function cannot be used after SORT and LIMIT"));
    }

    /**
     * Companion to {@link #testRuntimeTextSearchAfterUnionAllReachesTheBranches}: without a pipeline breaker in
     * either branch, the same push-down lands the filter as an ordinary index-backed search per branch - not a
     * runtime search on a merged column - so the query succeeds.
     */
    public void testRuntimeTextSearchAfterUnionAllWithoutBreakerReachesTheBranches() {
        var plan = optimize(fullTextAnalyzer().query("""
            FROM (FROM test | WHERE category == 1),
                 (FROM test | WHERE category == 2)
            | WHERE match(title, "data")
            """));

        List<SingleFieldFullTextFunction> searches = new ArrayList<>();
        plan.forEachDown(Filter.class, f -> f.condition().forEachDown(SingleFieldFullTextFunction.class, searches::add));
        assertThat(searches, hasSize(2));
        for (SingleFieldFullTextFunction search : searches) {
            assertThat(search.isRuntimeSearch(), is(false));
            assertThat(search.field(), instanceOf(FieldAttribute.class));
        }
    }

    /**
     * The pushed filter's source is the behavior this rule has to keep. A FORK filter keeps the WHERE the user wrote
     * after the FORK, so a search that lands above a branch LIMIT is reported there and the command is named "LIMIT".
     * A UnionAll filter takes the branch source. That source is the LIMIT, so the same check prints the LIMIT text and
     * the caret is on that LIMIT.
     */
    public void testPushedFilterKeepsForkWhereSourceAndUnionBranchSource() {
        String fork = "FROM test | FORK (WHERE id > 0) (WHERE id < 10 | LIMIT 5) | WHERE match(title, \"data\")";
        int whereColumn = fork.lastIndexOf("| WHERE match") + "| ".length() + 1;
        assertThat(
            error(fullTextAnalyzer().query(fork)),
            startsWith("1:" + whereColumn + ": [MATCH] function cannot be used after LIMIT when it targets an indexed field")
        );

        String union = "FROM (FROM test | WHERE id > 0 | LIMIT 5), (FROM test | WHERE id < 10) | WHERE match(title, \"data\")";
        int limitColumn = union.indexOf("LIMIT 5") + 1;
        assertThat(
            error(fullTextAnalyzer().query(union)),
            startsWith("1:" + limitColumn + ": [MATCH] function cannot be used after LIMIT 5 when it targets an indexed field")
        );
    }

    /**
     * A subquery union whose filter sits above a pipeline breaker over the merge. Unlike the shapes above, the breaker
     * is above the union rather than in its branches, so the filter stays where it is and searches the merged column.
     */
    private static final String UNION_THEN_TOP_N = """
        FROM (FROM test | WHERE category == 1 %s),
             (FROM test | WHERE category == 2 %s)
        | SORT id | LIMIT 5
        """;

    private static String unionThenTopN(String firstBranch, String secondBranch) {
        return String.format(Locale.ROOT, UNION_THEN_TOP_N, firstBranch, secondBranch);
    }

    public void testRuntimeTextSearchRejectedAfterUnionAllOnMappedTextField() {
        var err = error(fullTextAnalyzer().query(unionThenTopN("", "") + "| WHERE match(title, \"data\")"));
        assertThat(err, containsString("[MATCH] function cannot search column [title] after subqueries in FROM"));
        // unlike after FORK, declaring an analyzer doesn't work here - TO_TEXT above the subqueries is pushed into them,
        // where the declaration lands on the mapped field and is rejected
        assertThat(err, containsString("Search [title] in the subqueries instead."));
        assertThat(err, not(containsString("TO_TEXT(")));
    }

    public void testRuntimeTextSearchRejectedAfterUnionAllWithConflictingAnalyzers() {
        var err = error(
            fullTextAnalyzer().query(
                unionThenTopN(
                    "| EVAL t = to_text(concat(title, body), {\"analyzer\": \"whitespace\"})",
                    "| EVAL t = to_text(concat(title, body), {\"analyzer\": \"simple\"})"
                ) + "| WHERE match(t, \"data\")"
            )
        );
        assertThat(err, containsString("[MATCH] function cannot search column [t] after subqueries in FROM"));
        assertThat(err, containsString("its subqueries analyze its values with different analyzers [simple] and [whitespace]"));
        assertThat(err, containsString("TO_TEXT(t, {\"analyzer\": ...})"));
        // declaring nothing is declaring the standard analyzer, in whichever order the branches come
        for (var branches : List.of(
            List.of("| EVAL t = to_text(concat(title, body), {\"analyzer\": \"whitespace\"})", "| EVAL t = to_text(concat(title, body))"),
            List.of("| EVAL t = to_text(concat(title, body))", "| EVAL t = to_text(concat(title, body), {\"analyzer\": \"whitespace\"})")
        )) {
            err = error(fullTextAnalyzer().query(unionThenTopN(branches.get(0), branches.get(1)) + "| WHERE match_phrase(t, \"data\")"));
            assertThat(err, containsString("different analyzers [standard] and [whitespace]"));
        }
    }

    public void testRuntimeTextSearchRejectedAfterUnionAllOfMappedAndDeclaredColumn() {
        // the merged column loses the mapping either way, so the mapped rows are analyzed with standard
        String declared = "| EVAL title = to_text(concat(title, \"\"), {\"analyzer\": \"whitespace\"})";
        for (var branches : List.of(List.of("", declared), List.of(declared, ""))) {
            var err = error(fullTextAnalyzer().query(unionThenTopN(branches.get(0), branches.get(1)) + "| WHERE title : \"data\""));
            assertThat(err, containsString("[:] operator cannot search column [title] after subqueries in FROM"));
            assertThat(err, containsString("different analyzers [standard] and [whitespace]"));
            assertThat(err, containsString("Search [title] in the subqueries instead."));
            assertThat(err, not(containsString("TO_TEXT(")));
        }
    }

    public void testRuntimeTextSearchRejectedAfterUnionAllOfForksOnMappedTextField() {
        // each subquery's column is merged again by its own FORK, so the mapped field sits one merge further down
        String fork = "| FORK (WHERE id > 0) (WHERE id <= 0)";
        var err = error(fullTextAnalyzer().query(unionThenTopN(fork, fork) + "| WHERE match(title, \"data\")"));
        assertThat(err, containsString("[MATCH] function cannot search column [title] after subqueries in FROM"));
        assertThat(err, containsString("rather than the analyzer mapped for [title]"));
    }

    public void testRuntimeTextSearchRejectedAfterNestedUnionAllWithConflictingAnalyzers() {
        // the nested merge disagrees with itself, while its first branch agrees with the outer one's other branch
        var err = error(fullTextAnalyzer().query("""
            FROM (FROM (FROM test | WHERE category == 1 | EVAL t = to_text(concat(title, body), {"analyzer": "whitespace"})),
                       (FROM test | WHERE category == 2 | EVAL t = to_text(concat(title, body), {"analyzer": "simple"}))),
                 (FROM test | WHERE category == 3 | EVAL t = to_text(concat(title, body), {"analyzer": "whitespace"}))
            | SORT id | LIMIT 5
            | WHERE match(t, "data")
            """));
        assertThat(err, containsString("[MATCH] function cannot search column [t] after subqueries in FROM"));
        assertThat(err, containsString("different analyzers [simple] and [whitespace]"));
    }

    public void testRuntimeTextSearchRejectedAfterUnionAllOfMappedAndStandardDeclaredColumn() {
        // declaring the standard analyzer in the other branch does not restore the mapped rows' analyzer, whichever
        // branch comes first and so lends the merged column its declaration
        String declared = "| EVAL title = to_text(concat(title, \"\"), {\"analyzer\": \"standard\"})";
        for (var branches : List.of(List.of("", declared), List.of(declared, ""))) {
            var err = error(fullTextAnalyzer().query(unionThenTopN(branches.get(0), branches.get(1)) + "| WHERE match(title, \"data\")"));
            assertThat(err, containsString("[MATCH] function cannot search column [title] after subqueries in FROM"));
            assertThat(err, containsString("rather than the analyzer mapped for [title]"));
        }
    }

    public void testRuntimeTextSearchAllowedAfterUnionAllWithInlineDeclaredAnalyzer() {
        // the declaration is pushed into the subqueries like any conversion, and lands on a computed column, where it is allowed
        optimize(
            fullTextAnalyzer().query(
                unionThenTopN(
                    "| EVAL t = to_text(concat(title, body), {\"analyzer\": \"whitespace\"})",
                    "| EVAL t = to_text(concat(title, body), {\"analyzer\": \"simple\"})"
                ) + "| WHERE match(to_text(t, {\"analyzer\": \"whitespace\"}), \"data\")"
            )
        );
    }

    public void testRuntimeTextSearchAllowedAfterUnionAllWithAgreeingAnalyzers() {
        String declared = "| EVAL t = to_text(concat(title, body), {\"analyzer\": \"whitespace\"})";
        optimize(fullTextAnalyzer().query(unionThenTopN(declared, declared) + "| WHERE match(t, \"data\")"));
        // a branch that does not produce the column at all is filled with nulls, which have nothing to analyze
        optimize(fullTextAnalyzer().query(unionThenTopN(declared, "") + "| WHERE match(t, \"data\")"));
        // and no branch computing the column without a declaration is the standard analyzer everywhere
        String undeclared = "| EVAL t = to_text(concat(title, body))";
        optimize(fullTextAnalyzer().query(unionThenTopN(undeclared, undeclared) + "| WHERE match(t, \"data\")"));
    }

    public void testRuntimeTextSearchAllowedAfterForkWithInlineDeclaredAnalyzer() {
        // TO_TEXT declares the analyzer for every row of the merged column right where it is searched, so nothing is
        // substituted - exactly what the rejection of the undeclared column suggests writing
        String search = "match(to_text(title, {\"analyzer\": \"whitespace\"}), \"data\")";
        optimize(fullTextAnalyzer().query(HYBRID_FORK + "| KEEP title | WHERE " + search));
        optimize(fullTextAnalyzer().query(HYBRID_FORK + "| KEEP title | WHERE match_phrase" + search.substring("match".length())));
    }

    public void testRuntimeTextSearchRejectedAfterForkNestedInSubqueryBranch() {
        // The bare FORK at the top of the subquery branch is lifted into the enclosing union by compaction, so no
        // Fork node survives for the after-FORK check; the query is still rejected, by the SORT+LIMIT (TopN) check
        // on the lifted branches instead.
        var err = error(fullTextAnalyzer().query("""
            FROM (FROM test | FORK (WHERE match(title, "fox") | SORT id | LIMIT 5)
                                   (WHERE category == 1       | SORT id | LIMIT 5)),
                 (FROM test | WHERE category == 2 | SORT id | LIMIT 5)
            | WHERE match(title, "data")
            """));
        assertThat(err, containsString("[MATCH] function cannot be used after SORT and LIMIT when it targets an indexed field"));
    }

    /**
     * The full-text filter of an aggregate function is evaluated by the aggregation. The optimizer has the final say on which
     * filters remain there: one shared by all the aggregate functions becomes a WHERE that is pushed into the FORK branches.
     */
    /**
     * A command that only runs on the coordinator takes the aggregation there. A filter shared by all the aggregate
     * functions becomes a WHERE that is pushed below a LOOKUP JOIN, to the shards, so only the optimized plan can tell.
     */
    public void testFullTextInStatsFilterAfterCoordinatorCommands() {
        String lookup = "FROM test | EVAL language_code = id | LOOKUP JOIN _coordinator:languages_lookup ON language_code";
        String stats = " | STATS c = COUNT(*) WHERE match(title, \"Meditation\")";
        optimize(fullTextAnalyzer().addLanguagesLookup().query(lookup + stats));
        var err = error(fullTextAnalyzer().addLanguagesLookup().query(lookup + stats + ", d = COUNT(*)"));
        assertThat(err, containsString("[MATCH] function cannot be used after LOOKUP when it targets an indexed field"));

        // nothing is pushed below CHANGE_POINT
        for (String aggs : List.of(stats, stats + ", d = COUNT(*)")) {
            err = error(fullTextAnalyzer().query("FROM test | CHANGE_POINT id ON id" + aggs));
            assertThat(aggs, err, containsString("[MATCH] function cannot be used after CHANGE_POINT when it targets an indexed field"));
        }
        // a plain WHERE right after CHANGE_POINT is rejected already by the analyzer, and names CHANGE_POINT, not the SORT and
        // LIMIT of its plan
        var e = expectThrows(
            VerificationException.class,
            () -> fullTextAnalyzer().query("FROM test | CHANGE_POINT id ON id | WHERE match(title, \"Meditation\")")
        );
        assertThat(e.getMessage(), containsString("[MATCH] function cannot be used after CHANGE_POINT"));
        assertThat(e.getMessage(), not(containsString("SORT and LIMIT")));
    }

    /**
     * A filter is pushed below an ENRICH that runs on the coordinator, to the shards, unless it needs the fields that
     * the ENRICH adds. That goes for a WHERE and for the filter shared by all the aggregate functions of a STATS, which
     * becomes one.
     */
    public void testFullTextAfterCoordinatorEnrich() {
        String enrich = "FROM test | EVAL language_code = id | ENRICH _coordinator:languages ON language_code";
        String match = "match(title, \"Meditation\")";
        String both = match + " OR language_name == \"English\"";

        optimize(coordinatorEnrichAnalyzer().query(enrich + " | WHERE " + match));
        optimize(coordinatorEnrichAnalyzer().query(enrich + " | STATS c = COUNT(*) WHERE " + match));

        // the subquery runs on its own, its ENRICH doesn't take the rows of the main query to the coordinator
        optimize(coordinatorEnrichAnalyzer().query("FROM test | WHERE id IN (" + enrich + " | KEEP id) | WHERE " + match));

        String error = "[MATCH] function cannot be used in a filter that stays after ENRICH _coordinator:";
        assertThat(error(coordinatorEnrichAnalyzer().query(enrich + " | WHERE " + both)), containsString(error));
        assertThat(error(coordinatorEnrichAnalyzer().query(enrich + " | STATS c = COUNT(*) WHERE " + both)), containsString(error));
        // not shared by all the aggregate functions, so it stays in the aggregation
        assertThat(
            error(coordinatorEnrichAnalyzer().query(enrich + " | STATS c = COUNT(*) WHERE " + match + ", d = COUNT(*)")),
            containsString("[MATCH] function cannot be used after ENRICH when it targets an indexed field")
        );
    }

    private TestAnalyzer coordinatorEnrichAnalyzer() {
        return analyzer().addIndex("test", "mapping-full_text_search.json")
            .addEnrichPolicy(Enrich.Mode.COORDINATOR, MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json");
    }

    /**
     * The subquery is checked on its own, so a full-text filter in it after its {@code LOOKUP JOIN _coordinator:} is rejected.
     */
    public void testFullTextAfterCoordinatorLookupJoinInInSubquery() {
        var err = error(fullTextAnalyzer().addLanguagesLookup().query("""
            FROM test
            | WHERE id IN (FROM test | EVAL language_code = id | LOOKUP JOIN _coordinator:languages_lookup ON language_code
              | WHERE match(title, "Meditation") OR language_name == "English" | KEEP id)
            """));
        assertThat(err, containsString("references both data-side and lookup-side fields after LOOKUP JOIN _coordinator:"));
    }

    /**
     * A {@code UnionAll} in the subquery makes the analyzer leave the check of the commands before the filter to this pass, on the
     * plan the filter has been pushed down in, and the filter can't move past the LIMIT.
     */
    public void testFullTextAfterLimitWithUnionAllInInSubquery() {
        var err = error(fullTextAnalyzer().query("""
            FROM test
            | LIMIT 5
            | WHERE id IN (FROM test, (FROM test) | KEEP id)
            | WHERE match(title, "Meditation")
            """));
        assertThat(err, containsString("[MATCH] function cannot be used after LIMIT"));
    }

    public void testFullTextAfterLimitWithUnionAllInJoinSubquery() {
        assumeTrue("requires JOIN on subqueries", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        var err = error(analyzer().addEmployees("test").addLanguages().query("""
            FROM test
            | LIMIT 5
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages, (FROM languages)) ON language_code
            | WHERE MATCH(first_name, "x")
            """));
        assertThat(err, containsString("[MATCH] function cannot be used after LIMIT"));
    }

    public void testFullTextInStatsFilterAfterFork() {
        String fork = "FROM test | FORK (WHERE id > 0) (WHERE id > 1) | STATS c = COUNT(*) WHERE ";
        for (String ftf : List.of("kql(\"title: Meditation\")", "qstr(\"title: Meditation\")")) {
            optimize(fullTextAnalyzer().query(fork + ftf));
            optimize(fullTextAnalyzer().query(fork + ftf + ", d = MAX(id) WHERE " + ftf));

            var err = error(fullTextAnalyzer().query(fork + ftf + ", d = COUNT(*)"));
            assertThat(ftf, err, containsString(" function cannot be used after FORK"));
        }
    }

    /**
     * INLINE STATS keeps the rows tied to their documents. In the optimized plan its aggregation is on the right of a join,
     * and must not be taken for the one of a STATS, nor the join for a command that runs on the coordinator.
     */
    public void testFullTextInStatsFilterAfterInlineStats() {
        assumeTrue("INLINE STATS must be enabled", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        for (String ftf : List.of("match(title, \"Meditation\")", "qstr(\"title: Meditation\")")) {
            String stats = " | STATS c = COUNT(*) WHERE " + ftf + ", d = COUNT(*)";
            optimize(fullTextAnalyzer().query("FROM test | INLINE STATS m = MAX(id)" + stats));
            optimize(fullTextAnalyzer().query("FROM test | INLINE STATS m = MAX(id) + 1 BY category" + stats));
        }
    }

    /**
     * The subquery of {@code IN} runs as a query of its own, before the main one. Its LIMIT or STATS doesn't move the
     * aggregation of the main query to the coordinator, unlike the same commands in the main query.
     */
    public void testFullTextInStatsFilterWithInSubquery() {
        for (String ftf : List.of("match(title, \"Meditation\")", "qstr(\"title: Meditation\")")) {
            for (String subquery : List.of("(FROM test | SORT id | LIMIT 3 | KEEP id)", "(FROM test | STATS id = MAX(id))")) {
                String in = "id IN " + subquery;
                optimize(fullTextAnalyzer().query("FROM test | WHERE " + in + " | STATS c = COUNT(*) WHERE " + ftf + ", d = COUNT(*)"));
                optimize(fullTextAnalyzer().query("FROM test | STATS c = COUNT(*) WHERE " + ftf + " AND " + in + ", d = COUNT(*)"));
                optimize(fullTextAnalyzer().query("FROM test | STATS c = COUNT(*) WHERE " + ftf + ", d = COUNT(*) WHERE " + in));

                // the same command in the main query is rejected, already by the analyzer. Below the join it tells that
                // only the subquery is skipped, not both of its sides.
                for (String limit : List.of("LIMIT 10 | WHERE " + in, "WHERE " + in + " | LIMIT 10")) {
                    String query = "FROM test | " + limit + " | STATS c = COUNT(*) WHERE " + ftf + ", d = COUNT(*)";
                    var e = expectThrows(VerificationException.class, () -> fullTextAnalyzer().query(query));
                    assertThat(query, e.getMessage(), containsString(" function cannot be used after LIMIT"));
                }
            }
        }
    }

    /**
     * A column that is an alias of an indexed field looks like one to search row by row in the analyzed plan, but the
     * optimizer replaces it with the field, making it a Lucene query that the aggregation can't evaluate after LIMIT.
     */
    public void testFullTextInStatsFilterOnAliasedField() {
        String stats = " | STATS c = COUNT(*) WHERE match(t, \"Meditation\"), d = COUNT(*)";
        for (String commands : List.of("RENAME title AS t | LIMIT 10", "LIMIT 10 | RENAME title AS t", "EVAL t = title | LIMIT 10")) {
            var err = error(fullTextAnalyzer().query("FROM test | " + commands + stats));
            assertThat(commands, err, containsString("[MATCH] function cannot be used after LIMIT when it targets an indexed field"));
        }
        optimize(fullTextAnalyzer().query("FROM test | RENAME title AS t" + stats));
        optimize(fullTextAnalyzer().query("FROM test | EVAL t = title" + stats));
    }

    public void testRuntimeTextSearchRejectedAfterForkThroughCast() {
        // a cast does not detach the column from the field behind it, so it is not a way around the restriction
        var err = error(fullTextAnalyzer().query(HYBRID_FORK + "| KEEP title | WHERE match(title::keyword, \"data\")"));
        assertThat(err, containsString("[MATCH] function cannot search column [title] after FORK"));
    }

    public void testRuntimeTextSearchAllowedAfterForkWhenBranchesMvExpand() {
        // MV_EXPAND already made the column non-indexed inside the branch, so no branch hands the merge a mapped
        // field and this stays the pre-existing MV_EXPAND behaviour rather than becoming a FORK rejection
        optimize(fullTextAnalyzer().query("""
            FROM test
            | FORK (WHERE match(body, "fox") | MV_EXPAND title | SORT id | LIMIT 5)
                   (WHERE category == 1      | MV_EXPAND title | SORT id | LIMIT 5)
            | WHERE match(title, "data")
            """));
    }

    public void testHighlightAfterForkIsNotRestricted() {
        // HIGHLIGHT holds full-text functions too, but it analyzes row by row through a MemoryIndex whether or not
        // a FORK precedes it, so the restriction must not reach it even in the shape that blocks push-down
        optimize(fullTextAnalyzer().minimumTransportVersion(Highlight.ESQL_HIGHLIGHT).query(HYBRID_FORK + "| HIGHLIGHT \"data\" ON title"));
    }

    /**
     * A full-text WHERE after HIGHLIGHT is only accepted once the optimizer pushes it below HIGHLIGHT. An INLINE STATS whose
     * output is kept blocks that push-down, so the second WHERE stays above the first HIGHLIGHT and is rejected here even
     * though analysis accepted it. Without the INLINE STATS the WHERE moves below HIGHLIGHT and the plan is accepted.
     */
    public void testFullTextWhereAfterHighlightBlockedByInlineStats() {
        assumeTrue("INLINE STATS must be enabled", INLINE_STATS.isEnabled());
        assumeHighlightImplicitQueryAndFieldsEnabled();
        TestAnalyzer analyzer = fullTextAnalyzer().minimumTransportVersion(Highlight.ESQL_HIGHLIGHT_IMPLICIT_QUERY_AND_FIELDS);

        var err = error(analyzer.query("""
            FROM test
            | WHERE MATCH(title, "fox")
            | HIGHLIGHT ON title
            | INLINE STATS c = COUNT(*)
            | WHERE MATCH(body, "dog")
            | HIGHLIGHT ON body
            """));
        assertThat(err, containsString("[MATCH] function cannot be used after HIGHLIGHT when it targets an indexed field"));

        optimize(analyzer.query("""
            FROM test
            | WHERE MATCH(title, "fox")
            | HIGHLIGHT ON title
            | WHERE MATCH(body, "dog")
            | HIGHLIGHT ON body
            """));
    }

    /**
     * KNN over a non-index-mapped field or expression must be rejected on the coordinator when any participating node
     * (e.g. a CCS remote, or a not-yet-upgraded node during a rolling upgrade) predates {@link Knn#ESQL_KNN_RUNTIME_FIELD}:
     * such a node mis-plans the runtime path and fails deep on the data node. Here we pin the minimum version just below
     * the feature and expect a clean verification failure rather than that late data-node error.
     * <p>
     * The guard runs on the optimized plan (see {@link LogicalVerifier}), so this is exercised through {@code optimize} rather
     * than analysis alone: {@code runtime_vector} comes from a {@code ROW}, has no index field behind it, and stays a runtime
     * search all the way through push-down.
     */
    public void testKnnRuntimeRejectedOnOlderTransportVersion() {
        assumeKnnRuntimeEnabled();
        var e = expectThrows(VerificationException.class, () -> optimizeBelowKnnRuntimeVersion(subqueryAnalyzer(), """
            ROW runtime_vector = TO_DENSE_VECTOR([1.0, 0.0, 0.0])
            | WHERE KNN(runtime_vector, [1.0, 0.0, 0.0])
            | LIMIT 10
            """));
        assertThat(
            e.getMessage(),
            containsString("KNN over a non-index-mapped field or expression is not supported on every participating node")
        );
    }

    /**
     * Test that LogicalVerifier does not falsely reject a KNN query whose field is resolved to an index-backed field only after the
     * optimizer runs. In the test query, colors index has a dense_vector field rgb_vector, while languages index does not. During
     * analysis phase, the rgb_vector field is a reference attribute from UnionAll output and Knn.isRuntimeSearch() falsely returns true.
     * The optimizer later resolves the rgb_vector field to an index-backed field attribute at which point Knn.isRuntimeSearch() is false.
     */
    public void testKnnIndexBackedInUnionAllSubqueryAllowedOnOlderTransportVersion() {
        assumeKnnRuntimeEnabled();
        var plan = optimizeBelowKnnRuntimeVersion(subqueryAnalyzer(), """
            FROM colors, (FROM languages)
            | WHERE KNN(rgb_vector, "007800")
            | LIMIT 10
            """);
        Knn knn = findKnn(plan);
        assertThat(knn.isRuntimeSearch(), is(false));
        assertThat(knn.field(), instanceOf(FieldAttribute.class));
    }

    /**
     * A FORK over a subquery union whose subqueries end in an unbounded SORT, followed by a KNN. The union gets an implicit
     * LIMIT in each subquery before the FORK decides whether it takes the filter, the same order as the FORK keyword search
     * above. The KNN is accepted, and the filter stays above the FORK where the KNN is a runtime search on the merged column.
     */
    public void testKnnAfterForkOverUnionWithUnboundedSort() {
        assumeKnnRuntimeEnabled();
        // a runtime KNN needs every node to know it, so the test pins the current version in both version modes
        var plan = optimizeWithMinimumVersion(subqueryAnalyzer(), TransportVersion.current(), """
            FROM (FROM colors | SORT id), (FROM colors | SORT id)
            | FORK (WHERE id > 0) (WHERE id < 10)
            | WHERE KNN(rgb_vector, "007800")
            """);
        findKnn(plan);
    }

    // Older nodes don't support runtime MATCH options (see Match#writeTo)
    public void testRuntimeMatchWithOptionsRejectedOnOlderTransportVersion() {
        var e = expectThrows(VerificationException.class, () -> optimizeBelowSearchFunctionOptionsVersion(fullTextAnalyzer(), """
            ROW t = TO_TEXT("the quick brown fox")
            | WHERE MATCH(t, "quick fox", {"operator": "AND"})
            """));
        assertThat(e.getMessage(), containsString(RUNTIME_MATCH_OPTIONS_UNSUPPORTED));
    }

    public void testRuntimeKeywordMatchWithLenientRejectedOnOlderTransportVersion() {
        var e = expectThrows(VerificationException.class, () -> optimizeBelowSearchFunctionOptionsVersion(fullTextAnalyzer(), """
            ROW k = "fox"
            | WHERE MATCH(k, "fox", {"lenient": true})
            """));
        assertThat(e.getMessage(), containsString(RUNTIME_MATCH_OPTIONS_UNSUPPORTED));
    }

    public void testRuntimeMatchWithoutOptionsAllowedOnOlderTransportVersion() {
        var plan = optimizeBelowSearchFunctionOptionsVersion(fullTextAnalyzer(), """
            ROW t = TO_TEXT("the quick brown fox")
            | WHERE MATCH(t, "quick fox")
            """);
        assertThat(findMatch(plan).isRuntimeSearch(), is(true));
    }

    public void testCountDistinctExactRejectedOnOlderTransportVersion() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        TestAnalyzer analyzer = analyzerWithEnrichPolicies().addIndex("test_all", "mapping-all-types.json");
        TransportVersion previous = TransportVersionUtils.getPreviousVersion(CountDistinctExact.ESQL_COUNT_DISTINCT_EXACT);

        // Ungrouped single-agg CDE on an allowed type is rewritten to GA operators before LogicalVerifier runs.
        var ungroupedOnOld = optimizeWithMinimumVersion(analyzer, previous, "FROM test_all | STATS COUNT_DISTINCT_EXACT(long)");
        assertNotNull(ungroupedOnOld);
        assertFalse(
            "expected ungrouped CDE to be rewritten before transport verification:\n" + ungroupedOnOld,
            ungroupedOnOld.anyMatch(p -> p.expressions().stream().anyMatch(e -> e.anyMatch(CountDistinctExact.class::isInstance)))
        );

        // Grouped CDE is not rewritten and remains rejected on nodes predating ESQL_COUNT_DISTINCT_EXACT.
        var groupedError = expectThrows(
            VerificationException.class,
            () -> optimizeWithMinimumVersion(analyzer, previous, "FROM test_all | STATS COUNT_DISTINCT_EXACT(long) BY keyword")
        );
        assertThat(groupedError.getMessage(), containsString("COUNT_DISTINCT_EXACT is not supported on every participating node"));

        // Ungrouped DOUBLE CDE is skipped by the rewrite and remains rejected on older nodes.
        var doubleError = expectThrows(
            VerificationException.class,
            () -> optimizeWithMinimumVersion(analyzer, previous, "FROM test_all | STATS COUNT_DISTINCT_EXACT(double)")
        );
        assertThat(doubleError.getMessage(), containsString("COUNT_DISTINCT_EXACT is not supported on every participating node"));

        var plan = optimizeWithMinimumVersion(
            analyzer,
            CountDistinctExact.ESQL_COUNT_DISTINCT_EXACT,
            "FROM test_all | STATS COUNT_DISTINCT_EXACT(long) BY keyword"
        );
        assertNotNull(plan);
    }

    public void testAddTopNPreFilterKeptForCountDistinctExact() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        TestAnalyzer analyzer = analyzerWithEnrichPolicies().addIndex("test_all", "mapping-all-types.json");
        LogicalPlan plan = optimizeWithMinimumVersion(
            analyzer,
            TransportVersion.current(),
            "FROM test_all | STATS COUNT_DISTINCT_EXACT(double) BY long, keyword | SORT long | LIMIT 10"
        );
        Holder<Aggregate> aggHolder = new Holder<>();
        plan.forEachDown(Aggregate.class, aggHolder::setIfAbsent);
        assertNotNull("expected Aggregate in plan: " + plan, aggHolder.get());
        assertThat("expected TopNPreFilter directly below Aggregate: " + plan, aggHolder.get().child(), instanceOf(TopNPreFilter.class));
    }

    public void testDoubleLiteralSurrogateMatchesBitEquality() {
        double nonCanonicalNaN = Double.longBitsToDouble(0x7ff8_0000_0000_0001L);
        assertDoubleLiteralSurrogate(List.of(-0.0, 0.0), Literal.TRUE, 2L);
        assertDoubleLiteralSurrogate(List.of(Double.NaN, nonCanonicalNaN), Literal.TRUE, 1L);
        assertDoubleLiteralSurrogate(Arrays.asList(-0.0, 0.0, 0.0, Double.NaN, nonCanonicalNaN, null), Literal.TRUE, 3L);
        assertDoubleLiteralSurrogate(List.of(-0.0, 0.0), Literal.FALSE, 2L);

        // Multi-run input with -0.0/0.0/NaN duplicates spread across runs.
        List<Double> multiRun = new ArrayList<>(206);
        multiRun.add(-0.0);
        multiRun.add(Double.NaN);
        for (int i = 100; i < 200; i++) {
            multiRun.add((double) i);
        }
        multiRun.add(0.0);
        multiRun.add(null);
        for (int i = 0; i < 100; i++) {
            multiRun.add((double) i);
        }
        multiRun.add(nonCanonicalNaN);
        multiRun.add(-0.0);
        assertDoubleLiteralSurrogate(multiRun, Literal.TRUE, 202L);

        // Strictly descending input with signed-zero/NaN/null duplicates.
        List<Double> descending = new ArrayList<>(206);
        descending.add(nonCanonicalNaN);
        for (int i = 199; i >= 1; i--) {
            descending.add((double) i);
        }
        descending.add(0.0);
        descending.add(null);
        descending.add(-0.0);
        descending.add(Double.NaN);
        descending.add(0.0);
        assertDoubleLiteralSurrogate(descending, Literal.TRUE, 202L);

        var allNulls = new CountDistinctExact(Source.EMPTY, new Literal(Source.EMPTY, Arrays.asList((Double) null, null), DataType.DOUBLE));
        var allNullsCase = as(allNulls.surrogate(), Case.class);
        assertTrue(allNullsCase.children().get(1).foldable());
        assertThat(allNullsCase.children().get(1).fold(FoldContext.small()), equalTo(0L));
    }

    public void testDoubleLiteralSurrogateRespectsFoldLimit() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        // Two ascending runs ([100..199, 0..99]) would trigger JDK DualPivotQuicksort merge-run allocations.
        List<Double> values = new ArrayList<>(200);
        for (int i = 100; i < 200; i++) {
            values.add((double) i);
        }
        for (int i = 0; i < 100; i++) {
            values.add((double) i);
        }
        var literal = new Literal(Source.EMPTY, values, DataType.DOUBLE);
        TestAnalyzer analyzer = analyzerWithEnrichPolicies().addIndex("test_all", "mapping-all-types.json");
        LogicalPlan analyzed = analyzer.minimumTransportVersion(TransportVersion.current())
            .query("FROM test_all | STATS c = COUNT_DISTINCT_EXACT(double)")
            .transformExpressionsUp(CountDistinctExact.class, e -> new CountDistinctExact(e.source(), literal));

        long exactCharge = RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + 200L * Long.BYTES);

        // Limit one byte below the exact long[] charge must fail.
        LogicalPlanOptimizer tightOptimizer = new LogicalPlanOptimizer(
            logicalOptimizerContext(TEST_CFG, new FoldContext(exactCharge - 1), TransportVersion.current())
        );
        expectThrows(FoldContext.FoldTooMuchMemoryException.class, () -> tightOptimizer.optimize(analyzed));

        // Limit equal to the exact long[] charge must succeed and fold to Literal(200L).
        LogicalPlanOptimizer exactOptimizer = new LogicalPlanOptimizer(
            logicalOptimizerContext(TEST_CFG, new FoldContext(exactCharge), TransportVersion.current())
        );
        LogicalPlan optimized = exactOptimizer.optimize(analyzed);
        Eval eval = optimized.collect(Eval.class).getFirst();
        Case caseExpr = as(eval.fields().getFirst().children().getFirst(), Case.class);
        assertThat(caseExpr.children().get(1), equalTo(new Literal(Source.EMPTY, 200L, DataType.LONG)));
    }

    private void assertDoubleLiteralSurrogate(List<Double> values, Literal filter, long expectedWhenNonEmpty) {
        var literal = new Literal(Source.EMPTY, values, DataType.DOUBLE);
        var agg = new CountDistinctExact(Source.EMPTY, literal, filter, CountDistinctExact.NO_WINDOW);
        var caseExpr = as(agg.surrogate(), Case.class);
        var condition = as(caseExpr.children().get(0), GreaterThan.class);
        var rowCount = as(condition.left(), Count.class);
        assertThat(rowCount.filter(), equalTo(filter));
        assertTrue(caseExpr.children().get(1).foldable());
        assertThat(caseExpr.children().get(1).fold(FoldContext.small()), equalTo(expectedWhenNonEmpty));
        assertThat(caseExpr.children().get(2), equalTo(new Literal(Source.EMPTY, 0L, DataType.LONG)));

        // Cross-check against the dedicated double aggregator's SingleState.
        var aggSupplier = new CountDistinctExactDoubleAggregatorFunctionSupplier();
        var breakerService = new NoneCircuitBreakerService();
        var bigArrays = new BigArrays(null, breakerService, "test");
        var ctx = new DriverContext(bigArrays, new BlockFactory(breakerService.getBreaker("test"), bigArrays), null);
        Block[] out = new Block[1];
        try (var single = aggSupplier.aggregator(ctx, List.of(0)); var builder = ctx.blockFactory().newDoubleBlockBuilder(values.size())) {
            for (Double value : values) {
                if (value == null) {
                    builder.appendNull();
                } else {
                    builder.appendDouble(value);
                }
            }
            try (
                var page = new Page(builder.build());
                BooleanVector noMask = ctx.blockFactory().newConstantBooleanVector(true, values.size())
            ) {
                single.addRawInput(page, noMask);
            }
            single.evaluateFinal(out, 0, ctx);
            assertThat(BlockUtils.toJavaObject(out[0], 0), equalTo(expectedWhenNonEmpty));
        } finally {
            Releasables.close(out);
        }
    }

    public void testCountDistinctExactRejectsUnsupportedGeoPoint() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        TestAnalyzer analyzer = analyzerWithEnrichPolicies().addIndex("test_all", "mapping-all-types.json");
        var e = expectThrows(
            VerificationException.class,
            () -> optimizeWithMinimumVersion(
                analyzer,
                TransportVersion.current(),
                "ROW p = TO_GEOPOINT(\"POINT (0 0)\") | STATS COUNT_DISTINCT_EXACT(p)"
            )
        );
        assertThat(e.getMessage(), containsString("type [geo_point]"));
    }

    public void testRuntimeMatchWithOptionsAllowedOnSearchFunctionOptionsVersion() {
        var plan = optimizeWithMinimumVersion(fullTextAnalyzer(), FullTextFunction.ESQL_OPTIONS_FOR_SEARCH_FUNCTIONS, """
            ROW t = TO_TEXT("the quick brown fox")
            | WHERE MATCH(t, "quick fox", {"operator": "AND"})
            """);
        assertThat(findMatch(plan).isRuntimeSearch(), is(true));
    }

    public void testIndexBackedMatchWithOptionsAllowedOnOlderTransportVersion() {
        // the coordinator-built query builder carries the options to older nodes
        var plan = optimizeBelowSearchFunctionOptionsVersion(fullTextAnalyzer(), """
            FROM test
            | WHERE MATCH(title, "quick fox", {"operator": "AND"})
            """);
        assertThat(findMatch(plan).isRuntimeSearch(), is(false));
    }

    public void testIndexBackedInUnionAllSubqueryMatchWithOptionsAllowedOnOlderTransportVersion() {
        // title is a runtime search on the merged column at analysis time, and only becomes index-backed once the
        // filter is pushed into the branches
        var plan = optimizeBelowSearchFunctionOptionsVersion(fullTextAnalyzer(), """
            FROM (FROM test | WHERE category == 1),
                 (FROM test | WHERE category == 2)
            | WHERE MATCH(title, "quick fox", {"operator": "AND"})
            """);

        List<Match> matches = new ArrayList<>();
        plan.forEachDown(LogicalPlan.class, node -> node.forEachExpression(Match.class, matches::add));
        assertThat(matches, hasSize(2));
        for (Match match : matches) {
            assertThat(match.isRuntimeSearch(), is(false));
            assertThat(match.field(), instanceOf(FieldAttribute.class));
        }
    }

    private static final String RUNTIME_MATCH_OPTIONS_UNSUPPORTED =
        "[MATCH] options on a non-index-mapped field or expression are not supported on every participating node";

    private static Match findMatch(LogicalPlan plan) {
        List<Match> functions = new ArrayList<>();
        plan.forEachDown(LogicalPlan.class, node -> node.forEachExpression(Match.class, functions::add));
        assertThat(functions, hasSize(1));
        return functions.getFirst();
    }

    private LogicalPlan optimizeBelowSearchFunctionOptionsVersion(TestAnalyzer analyzer, String query) {
        return optimizeWithMinimumVersion(
            analyzer,
            TransportVersionUtils.getPreviousVersion(FullTextFunction.ESQL_OPTIONS_FOR_SEARCH_FUNCTIONS),
            query
        );
    }

    private static void assumeKnnRuntimeEnabled() {
        assumeTrue("Knn on runtime expression requires corresponding capability", EsqlCapabilities.Cap.KNN_RUNTIME_FIELD.isEnabled());
    }

    private static Knn findKnn(LogicalPlan plan) {
        List<Knn> functions = new ArrayList<>();
        plan.forEachDown(LogicalPlan.class, node -> node.forEachExpression(Knn.class, functions::add));
        assertThat(functions, hasSize(1));
        return functions.getFirst();
    }

    /**
     * Analyze and optimize {@code query} with the cluster minimum transport version pinned just below
     * {@link Knn#ESQL_KNN_RUNTIME_FIELD} on both the analyzer and the optimizer, the way a real coordinator would. The runtime-KNN
     * support guard reads the optimizer's minimum version, so it must be set there and not only on the analyzer.
     */
    private LogicalPlan optimizeBelowKnnRuntimeVersion(TestAnalyzer analyzer, String query) {
        return optimizeWithMinimumVersion(analyzer, TransportVersionUtils.getPreviousVersion(Knn.ESQL_KNN_RUNTIME_FIELD), query);
    }

    private LogicalPlan optimizeWithMinimumVersion(TestAnalyzer analyzer, TransportVersion minimumVersion, String query) {
        LogicalPlan analyzed = analyzer.minimumTransportVersion(minimumVersion).query(query);
        LogicalPlanOptimizer optimizer = new LogicalPlanOptimizer(logicalOptimizerContext(TEST_CFG, FoldContext.small(), minimumVersion));
        return optimizer.optimize(analyzed);
    }

    private TestAnalyzer fullTextAnalyzer() {
        return analyzerWithEnrichPolicies().addIndex("test", "mapping-full_text_search.json");
    }

    private String error(LogicalPlan plan) {
        Throwable e = expectThrows(
            VerificationException.class,
            "Expected error for plan [" + plan + "] but no error was raised",
            () -> optimize(plan)
        );
        assertThat(e, instanceOf(VerificationException.class));

        String message = e.getMessage();
        assertTrue(message.startsWith("Found "));

        String pattern = "\nline ";
        int index = message.indexOf(pattern);
        return message.substring(index + pattern.length());
    }

    public void testRemoteEnrichAfterCoordinatorOnlyPlans() {
        var testAnalyzer = analyzer().addDefaultIndex()
            .addLanguagesLookup()
            .addTestLookup()
            .addAnalysisTestsInferenceResolution()
            .addEnrichPolicy(Enrich.Mode.REMOTE, MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json")
            .addEnrichPolicy(Enrich.Mode.COORDINATOR, MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json");

        String err;

        // Remote enrich is ok after limit
        optimize(testAnalyzer.query("""
            FROM test
            | LIMIT 10
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            | STATS count(*) BY language_name
            """));

        // Remote enrich is ok after topn
        optimize(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | SORT languages
            | ENRICH _remote:languages ON language_code
            """));
        optimize(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | SORT languages
            | LIMIT 2
            | ENRICH _remote:languages ON language_code
            """));

        // Remote enrich is ok before pipeline breakers
        optimize(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            | LIMIT 10
            """));

        optimize(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            | STATS count(*) BY language_name
            """));

        optimize(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            | STATS count(*) BY language_name
            | LIMIT 10
            """));

        optimize(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            | SORT language_name
            """));

        err = error(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | STATS count(*) BY language_code
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(err, containsString("4:3: ENRICH with remote policy can't be executed after [STATS count(*) BY language_code]@3:3"));

        if (EsqlCapabilities.Cap.INLINE_STATS.isEnabled()) {
            err = error(testAnalyzer.query("""
                FROM test
                | EVAL language_code = languages
                | INLINE STATS count(*) BY language_code
                | ENRICH _remote:languages ON language_code
                """));
            assertThat(
                err,
                containsString("4:3: ENRICH with remote policy can't be executed after [INLINE STATS count(*) BY language_code]@3:3")
            );
        }

        err = error(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | STATS count(*) BY language_code
            | EVAL x = 1
            | MV_EXPAND language_code
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(err, containsString("6:3: ENRICH with remote policy can't be executed after [STATS count(*) BY language_code]@3:3"));

        // Coordinator after remote is OK
        optimize(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            | ENRICH _coordinator:languages ON language_code
            """));

        err = error(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | ENRICH _coordinator:languages ON language_code
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString("4:3: ENRICH with remote policy can't be executed after [ENRICH _coordinator:languages ON language_code]@3:3")
        );

        err = error(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | ENRICH _coordinator:languages ON language_code
            | EVAL x = 1
            | MV_EXPAND language_name
            | DISSECT language_name "%{foo}"
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString("7:3: ENRICH with remote policy can't be executed after [ENRICH _coordinator:languages ON language_code]@3:3")
        );

        err = error(testAnalyzer.query("""
            FROM test
            | FORK (WHERE languages == 1) (WHERE languages == 2)
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString(
                "4:3: ENRICH with remote policy can't be executed after [FORK (WHERE languages == 1) (WHERE languages == 2)]@2:3"
            )
        );

        err = error(testAnalyzer.query("""
            FROM test
            | COMPLETION language_code = CONCAT("some prompt: ", first_name) WITH { "inference_id" : "completion-inference-id" }
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString(
                "ENRICH with remote policy can't be executed after "
                    + "[COMPLETION language_code = CONCAT(\"some prompt: \", first_name) "
                    + "WITH { \"inference_id\" : \"completion-inference-id\" }]@2:3"
            )
        );

        err = error(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | RERANK "test" ON first_name WITH { "inference_id" : "reranking-inference-id" }
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString(
                "ENRICH with remote policy can't be executed after "
                    + "[RERANK \"test\" ON first_name WITH { \"inference_id\" : \"reranking-inference-id\" }]@3:3"
            )
        );

        err = error(testAnalyzer.query("""
            FROM test
            | CHANGE_POINT salary ON languages
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(err, containsString("4:3: ENRICH with remote policy can't be executed after [CHANGE_POINT salary ON languages]@2:3"));
    }

    /**
     * The validation should not trigger for remote enrich after a lookup join. Lookup joins can be executed anywhere.
     */
    public void testRemoteEnrichAfterLookupJoin() {
        var testAnalyzer = analyzer().addDefaultIndex()
            .addLanguagesLookup()
            .addTestLookup()
            .addEnrichPolicy(Enrich.Mode.REMOTE, MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json");

        String lookupCommand = randomBoolean() ? "LOOKUP JOIN test_lookup ON languages" : "LOOKUP JOIN languages_lookup ON language_code";

        optimize(testAnalyzer.query(Strings.format("""
            FROM test
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            | %s
            """, lookupCommand)));

        optimize(testAnalyzer.query(Strings.format("""
            FROM test
            | EVAL language_code = languages
            | %s
            | ENRICH _remote:languages ON language_code
            """, lookupCommand)));

        optimize(testAnalyzer.query(Strings.format("""
            FROM test
            | EVAL language_code = languages
            | %s
            | ENRICH _remote:languages ON language_code
            | %s
            """, lookupCommand, lookupCommand)));

        optimize(testAnalyzer.query(Strings.format("""
            FROM test
            | EVAL language_code = languages
            | %s
            | EVAL x = 1
            | MV_EXPAND language_code
            | ENRICH _remote:languages ON language_code
            """, lookupCommand)));
    }

    public void testRemoteLookupJoinWithPipelineBreaker() {
        var testAnalyzer = analyzer().addIndex("test,remote:test", "mapping-default.json")
            .addLanguagesLookup()
            .addTestLookup()
            .addAnalysisTestsEnrichResolution();
        assertEquals(
            "1:92: LOOKUP JOIN with remote indices can't be executed after [STATS c = COUNT(*) by languages]@1:25",
            error(
                testAnalyzer.query(
                    "FROM test,remote:test | STATS c = COUNT(*) by languages "
                        + "| EVAL language_code = languages | LOOKUP JOIN languages_lookup ON language_code"
                )
            )
        );

        assertEquals(
            "1:72: LOOKUP JOIN with remote indices can't be executed after [SORT emp_no]@1:25",
            error(
                testAnalyzer.query(
                    "FROM test,remote:test | SORT emp_no | EVAL language_code = languages | LOOKUP JOIN languages_lookup ON language_code"
                )
            )
        );
        assertWarnings(
            "No limit defined, adding default limit of [1000]",
            "Line 1:25: SORT is followed by a LOOKUP JOIN which does not preserve order; "
                + "add another SORT after the LOOKUP JOIN if order is required"
        );

        testAnalyzer.stripErrorPrefix(true)
            .error(
                "FROM test,remote:test | LIMIT 2 | EVAL language_code = languages | LOOKUP JOIN languages_lookup ON language_code",
                equalTo("1:68: LOOKUP JOIN with remote indices can't be executed after [LIMIT 2]@1:25")
            );

        assertEquals(
            "1:96: LOOKUP JOIN with remote indices can't be executed after [ENRICH _coordinator:languages_coord]@1:58",
            error(
                testAnalyzer.query(
                    "FROM test,remote:test | EVAL language_code = languages | ENRICH _coordinator:languages_coord "
                        + "| LOOKUP JOIN languages_lookup ON language_code"
                )
            )
        );

        optimize(
            testAnalyzer.query(
                "FROM test,remote:test | EVAL language_code = languages | LOOKUP JOIN languages_lookup ON language_code | LIMIT 2"
            )
        );
    }

    public void testRemoteEnrichAfterLookupJoinWithPipelineBreakerCCS() {
        var testAnalyzer = analyzer().addIndex("test,remote:test", "mapping-default.json")
            .addLanguagesLookup()
            .addTestLookup()
            .addEnrichPolicy(Enrich.Mode.REMOTE, MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json")
            .addEnrichPolicy(
                Enrich.Mode.COORDINATOR,
                MATCH_TYPE,
                "languages_coord",
                "language_code",
                "languages_idx",
                "mapping-languages.json"
            );

        String err = error(testAnalyzer.query("""
            FROM test,remote:test
            | STATS c = COUNT(*) by languages
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString("4:3: LOOKUP JOIN with remote indices can't be executed after [STATS c = COUNT(*) by languages]@2:3")
        );

        err = error(testAnalyzer.query("""
            FROM test,remote:test
            | SORT emp_no
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(err, containsString("4:3: LOOKUP JOIN with remote indices can't be executed after [SORT emp_no]@2:3"));
        assertWarnings(
            "No limit defined, adding default limit of [1000]",
            "Line 2:3: SORT is followed by a LOOKUP JOIN which does not preserve order; "
                + "add another SORT after the LOOKUP JOIN if order is required"
        );

        testAnalyzer.stripErrorPrefix(true).error("""
            FROM test,remote:test
            | LIMIT 2
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | ENRICH _remote:languages ON language_code
            """, containsString("4:3: LOOKUP JOIN with remote indices can't be executed after [LIMIT 2]@2:3"));

        err = error(testAnalyzer.query("""
            FROM test,remote:test
            | EVAL language_code = languages
            | ENRICH _coordinator:languages_coord
            | LOOKUP JOIN languages_lookup ON language_code
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString("4:3: LOOKUP JOIN with remote indices can't be executed after [ENRICH _coordinator:languages_coord]@3:3")
        );
    }

    public void testRemoteEnrichAfterLookupJoinWithPipelineBreaker() {
        var testAnalyzer = analyzer().addDefaultIndex()
            .addLanguagesLookup()
            .addTestLookup()
            .addEnrichPolicy(Enrich.Mode.REMOTE, MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json")
            .addEnrichPolicy(
                Enrich.Mode.COORDINATOR,
                MATCH_TYPE,
                "languages_coord",
                "language_code",
                "languages_idx",
                "mapping-languages.json"
            );

        String err = error(testAnalyzer.query("""
            FROM test
            | STATS c = COUNT(*) by languages
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString("4:3: LOOKUP JOIN with remote indices can't be executed after [STATS c = COUNT(*) by languages]@2:3")
        );

        err = error(testAnalyzer.query("""
            FROM test
            | SORT emp_no
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(err, containsString("4:3: LOOKUP JOIN with remote indices can't be executed after [SORT emp_no]@2:3"));
        assertWarnings(
            "No limit defined, adding default limit of [1000]",
            "Line 2:3: SORT is followed by a LOOKUP JOIN which does not preserve order; "
                + "add another SORT after the LOOKUP JOIN if order is required"
        );

        testAnalyzer.stripErrorPrefix(true).error("""
            FROM test
            | LIMIT 2
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | ENRICH _remote:languages ON language_code
            """, containsString("4:3: LOOKUP JOIN with remote indices can't be executed after [LIMIT 2]@2:3"));

        err = error(testAnalyzer.query("""
            FROM test
            | EVAL language_code = languages
            | ENRICH _coordinator:languages_coord
            | LOOKUP JOIN languages_lookup ON language_code
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString("4:3: LOOKUP JOIN with remote indices can't be executed after [ENRICH _coordinator:languages_coord]@3:3")
        );
    }

    public void testDanglingOrderByMvExpand() {
        var testAnalyzer = analyzer().addDefaultIndex().addLanguagesLookup().addTestLookup().addAnalysisTestsEnrichResolution();

        var err = error(testAnalyzer.query("""
            FROM test
            | SORT languages
            | MV_EXPAND languages
            | WHERE languages == 1
            """));

        assertThat(err, is("""
            2:3: Unbounded SORT not supported yet [SORT languages] please add a LIMIT
            line 3:3: MV_EXPAND [MV_EXPAND languages] cannot yet have an unbounded SORT [SORT languages] before it: either move the SORT \
            after it, or add a LIMIT after the SORT"""));
    }

    /**
     * The full-text verifier runs twice: on the analyzed plan, where INLINE STATS is an {@link InlineStats}, and again on the
     * optimized plan, where {@code SubstituteSurrogatePlans} has turned it into an {@link InlineJoin}. The two node types never
     * coexist, so the verifier has to recognize the aggregate under either shape or a query would pass one phase and fail the
     * other. These queries reach {@code optimize} only if the analyzer accepted them, and {@code optimize} itself throws if the
     * post-optimization verifier rejects them.
     */
    public void testFullTextFunctionAfterInlineStatsAgreesAcrossVerificationPhases() {
        assumeTrue("INLINE STATS must be enabled", INLINE_STATS.isEnabled());

        var plan = optimize(defaultAnalyzer().query("""
            FROM test
            | INLINE STATS a = MAX(salary) BY gender
            | WHERE MATCH(first_name, "Anna")
            """));

        assertThat(plan.anyMatch(p -> p instanceof InlineStats), is(false));
        assertThat(plan.anyMatch(p -> p instanceof InlineJoin), is(true));
    }

    /**
     * An aggregate expression is rewritten by {@code ReplaceAggregateAggExpressionWithEval} into an Eval over the Aggregate, so
     * the Aggregate is no longer the root of the InlineJoin's right-hand side. The verifier has to search the whole subtree.
     */
    public void testFullTextFunctionAfterInlineStatsWithAggregateExpression() {
        assumeTrue("INLINE STATS must be enabled", INLINE_STATS.isEnabled());

        var plan = optimize(defaultAnalyzer().query("""
            FROM test
            | INLINE STATS a = MAX(salary) + 1 BY gender
            | WHERE MATCH(first_name, "Anna")
            """));

        var inlineJoins = plan.collect(p -> p instanceof InlineJoin);
        assertThat(inlineJoins, hasSize(1));
        var right = ((InlineJoin) inlineJoins.getFirst()).right();
        // the Aggregate sits below an Eval/Project rather than at the root of the right-hand side
        assertThat(right, not(instanceOf(Aggregate.class)));
        assertThat(right.anyMatch(p -> p instanceof Aggregate), is(true));
    }

    public void testDanglingOrderByInInlineStats() {
        assumeTrue("INLINE STATS must be enabled", INLINE_STATS.isEnabled());
        var testAnalyzer = analyzer().addDefaultIndex().addLanguagesLookup().addTestLookup().addAnalysisTestsEnrichResolution();

        var err = error(testAnalyzer.query("""
            FROM test
            | SORT languages
            | MV_EXPAND languages
            | INLINE STATS count(*) BY languages
            | INLINE STATS s = sum(salary) BY first_name
            """));

        assertThat(err, is("""
            2:3: Unbounded SORT not supported yet [SORT languages] please add a LIMIT
            line 3:3: MV_EXPAND [MV_EXPAND languages] cannot yet have an unbounded SORT [SORT languages] before it: either move the \
            SORT after it, or add a LIMIT after the SORT
            line 4:3: INLINE STATS [INLINE STATS count(*) BY languages] cannot yet have an unbounded SORT [SORT languages] before it: \
            either move the SORT after it, or add a LIMIT after the SORT
            line 5:3: INLINE STATS [INLINE STATS s = sum(salary) BY first_name] cannot yet have an unbounded SORT [SORT languages] before \
            it: either move the SORT after it, or add a LIMIT after the SORT"""));
    }

    /**
     * Renaming the sort key between an unbounded SORT and an MV_EXPAND used to make ReorderLimitProjectAndOrderBy lift the OrderBy
     * above the renaming Project, leaving the OrderBy with a dangling reference to the dropped column and tripping the
     * "optimized incorrectly" optimizer verifier.
     * <p>
     * The proper "unbounded SORT" message should be reported instead.
     * <p>
     * Same root cause as the DROP variant in <a href="https://github.com/elastic/elasticsearch/issues/148612">#148612</a>.
     */
    public void testDanglingOrderByInInlineStatsWithRenamedSortKey() {
        assumeTrue("INLINE STATS must be enabled", INLINE_STATS.isEnabled());
        var testAnalyzer = analyzer().addDefaultIndex().addLanguagesLookup().addTestLookup().addAnalysisTestsEnrichResolution();

        var err = error(testAnalyzer.query("""
            ROW a = 1
            | SORT a DESC
            | RENAME a AS b
            | MV_EXPAND b
            | INLINE STATS c = count(*)
            """));

        assertThat(err, is("""
            2:3: Unbounded SORT not supported yet [SORT a DESC] please add a LIMIT
            line 4:3: MV_EXPAND [MV_EXPAND b] cannot yet have an unbounded SORT [SORT a DESC] before it: either move the SORT after \
            it, or add a LIMIT after the SORT
            line 5:3: INLINE STATS [INLINE STATS c = count(*)] cannot yet have an unbounded SORT [SORT a DESC] before it: either move \
            the SORT after it, or add a LIMIT after the SORT"""));
    }

    /**
     * Dropping the sort key with a DROP between an unbounded SORT and an MV_EXPAND used to make ReorderLimitProjectAndOrderBy lift
     * the OrderBy above the dropping Project, tripping the "optimized incorrectly" optimizer verifier.
     * See <a href="https://github.com/elastic/elasticsearch/issues/148612">#148612</a>.
     */
    public void testDanglingOrderByInInlineStatsWithDroppedSortKey() {
        assumeTrue("INLINE STATS must be enabled", INLINE_STATS.isEnabled());
        var testAnalyzer = analyzer().addDefaultIndex().addLanguagesLookup().addTestLookup().addAnalysisTestsEnrichResolution();

        var err = error(testAnalyzer.query("""
            ROW x = "a b"
            | DISSECT x "%{y}"
            | SORT y
            | DROP y
            | MV_EXPAND x
            | INLINE STATS c = count(*)
            """));

        assertThat(err, is("""
            3:3: Unbounded SORT not supported yet [SORT y] please add a LIMIT
            line 5:3: MV_EXPAND [MV_EXPAND x] cannot yet have an unbounded SORT [SORT y] before it: either move the SORT after it, \
            or add a LIMIT after the SORT
            line 6:3: INLINE STATS [INLINE STATS c = count(*)] cannot yet have an unbounded SORT [SORT y] before it: either move \
            the SORT after it, or add a LIMIT after the SORT"""));
    }

    public void testEnrichRemoteRejected() {
        assumeTrue("requires EXTERNAL command capability", EsqlCapabilities.Cap.EXTERNAL_COMMAND.isEnabled());

        var testAnalyzer = externalCommand().addEnrichPolicy(
            Enrich.Mode.REMOTE,
            EnrichPolicy.MATCH_TYPE,
            "languages_policy",
            "language_code",
            "languages_idx",
            "mapping-languages.json"
        );
        var err = error(testAnalyzer.query("EXTERNAL \"" + S3_PATH + "\"" + """
            | EVAL x = TO_STRING(languages)
            | ENRICH _remote:languages_policy ON x
            """));
        assertThat(err, containsString("ENRICH with remote policy can't be executed after [EXTERNAL"));
        assertThat(
            err,
            containsString("federated data sources execute entirely on the coordinating node and are incompatible with remote ENRICH")
        );
    }

    public void testRemoteEnrichRejectedAfterEql() {
        String err = error(eqlAnalyzer().query("""
            EQL eql_test "process where true"
            | EVAL language_code = TO_INT(pid / 100)
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString(
                "3:3: ENRICH with remote policy can't be executed after [EQL eql_test \"process where true\"]@1:1"
                    + "; the EQL source command returns its events to the coordinating node and is incompatible with remote ENRICH"
            )
        );
    }

    public void testLookupJoinBeforeRemoteEnrichRejectedAfterEql() {
        String err = error(eqlAnalyzer().query("""
            EQL eql_test "process where true"
            | EVAL language_code = TO_INT(pid / 100)
            | LOOKUP JOIN languages_lookup ON language_code
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString("3:3: LOOKUP JOIN with remote indices can't be executed after [EQL eql_test \"process where true\"]@1:1")
        );
    }

    public void testRemoteEnrichAllowedAfterCoordinatorOnlyPlanInWhereInSubquery() {
        var testAnalyzer = analyzer().addDefaultIndex()
            .addEnrichPolicy(Enrich.Mode.REMOTE, MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json");
        optimize(testAnalyzer.query("""
            FROM test
            | WHERE languages IN (FROM test | STATS c = COUNT(*) BY languages | KEEP languages)
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            """));
    }

    public void testRemoteEnrichRejectedAfterEqlFilteredByWhereInSubquery() {
        String err = error(eqlAnalyzer().addDefaultIndex().query("""
            EQL eql_test "process where true"
            | EVAL languages = TO_INT(pid / 100)
            | WHERE languages IN (FROM test | KEEP languages)
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(
            err,
            containsString(
                "5:3: ENRICH with remote policy can't be executed after [EQL eql_test \"process where true\"]@1:1"
                    + "; the EQL source command returns its events to the coordinating node and is incompatible with remote ENRICH"
            )
        );
    }

    public void testRemoteEnrichRejectedAfterCoordinatorOnlyPlanFilteredByWhereInSubquery() {
        var testAnalyzer = analyzer().addDefaultIndex()
            .addEnrichPolicy(Enrich.Mode.REMOTE, MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json");
        String err = error(testAnalyzer.query("""
            FROM test
            | STATS c = COUNT(*) BY languages
            | WHERE c IN (FROM test | EVAL c = TO_LONG(languages) | KEEP c)
            | EVAL language_code = languages
            | ENRICH _remote:languages ON language_code
            """));
        assertThat(err, containsString("5:3: ENRICH with remote policy can't be executed after [STATS c = COUNT(*) BY languages]@2:3"));
    }

    /**
     * A remote index in the query a LOOKUP JOIN reads its rows from makes the join remote, in an IN subquery as in the main query,
     * so the join can't follow STATS.
     */
    public void testRemoteLookupJoinAfterStatsWithWhereInSubquery() {
        var testAnalyzer = analyzer().addDefaultIndex().addIndex("test,remote:test", "mapping-default.json").addLanguagesLookup();
        String expected = "LOOKUP JOIN with remote indices can't be executed after [STATS c = COUNT(*) BY languages]";
        assertThat(error(testAnalyzer.query("""
            FROM test
            | WHERE languages IN (FROM test,remote:test | STATS c = COUNT(*) BY languages | EVAL language_code = languages
              | LOOKUP JOIN languages_lookup ON language_code | KEEP languages)
            """)), containsString(expected));
        assertThat(error(testAnalyzer.query("""
            FROM test,remote:test
            | WHERE languages IN (FROM test | KEEP languages)
            | STATS c = COUNT(*) BY languages
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            """)), containsString(expected));
    }

    private TestAnalyzer eqlAnalyzer() {
        return analyzer().addIndex("eql_test", "mapping-eql_test.json")
            .addLanguagesLookup()
            .addEnrichPolicy(Enrich.Mode.REMOTE, MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json");
    }

    // Regression for #142026.
    public void testLoadModeUnmappedJoinKeyDoesNotCrashOptimizer() {
        assumeTrue(
            "requires optional_fields_load_with_lookup_join",
            EsqlCapabilities.Cap.OPTIONAL_FIELDS_LOAD_WITH_LOOKUP_JOIN.isEnabled()
        );
        var testAnalyzer = analyzer().addDefaultIndex().addSampleDataLookup();
        var analyzed = testAnalyzer.statement("""
            SET unmapped_fields="load";
            FROM test
            | KEEP message
            | LOOKUP JOIN sample_data_lookup ON message
            """);
        var optimized = optimize(analyzed);
        var message = singleValue(optimized.output().stream().filter(a -> "message".equals(a.name())).toList());
        assertThat("unmapped join key loaded from _source is keyword", message.dataType(), equalTo(DataType.KEYWORD));
    }

    public void testPruneEvalColumnsInForkWithStats() {
        var testAnalyzer = analyzer().addDefaultIndex();

        var err = error(testAnalyzer.query("FROM test | EVAL x = 1 | FORK (SORT x) | STATS y = COUNT(*)"));

        assertThat(err, is("1:32: Unbounded SORT not supported yet [SORT x] please add a LIMIT"));
    }

    public void testPruneEvalColumnsInForkWithStatsAndExpressionSorts() {
        var testAnalyzer = analyzer().addDefaultIndex();

        var err = error(testAnalyzer.query("FROM test | FORK (SORT emp_no + 1) (SORT emp_no - 1) | STATS y = COUNT(*)"));

        assertThat(err, is("""
            1:19: Unbounded SORT not supported yet [SORT emp_no + 1] please add a LIMIT
            line 1:37: Unbounded SORT not supported yet [SORT emp_no - 1] please add a LIMIT"""));
    }

    public void testPruneEvalColumnsInForkWithStatsAndSingleExpressionSort() {
        var testAnalyzer = analyzer().addDefaultIndex();

        var err = error(testAnalyzer.query("FROM test | FORK (SORT emp_no + 1) | STATS y = COUNT(*)"));

        assertThat(err, is("1:19: Unbounded SORT not supported yet [SORT emp_no + 1] please add a LIMIT"));
    }

    // LIKE/RLIKE constant-expression tests: pattern folding happens in the optimizer, not the analyzer.

    /**
     * LIKE with a foldable CONCAT expression is folded by ConstantFolding in the optimizer, then
     * routed through {@code ReplaceRegexMatch}. As for an inline {@code LIKE "Anna*"}, the prefix
     * pattern decomposes into a {@link StartsWith}, keeping both paths consistent.
     */
    public void testLikeConstantExpressionFoldsToStartsWith() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | where first_name like concat(\"Anna\", \"*\")"));
        var filter = as(as(plan, Limit.class).child(), Filter.class);
        StartsWith startsWith = as(filter.condition(), StartsWith.class);
        assertEquals("Anna", BytesRefs.toString(as(startsWith.prefix(), Literal.class).value()));
    }

    /**
     * RLIKE with a foldable CONCAT expression is folded by ConstantFolding in the optimizer into a concrete RLike.
     */
    public void testRLikeConstantExpressionFoldsToRLike() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | where first_name rlike concat(\"Anna\", \".*\")"));
        var filter = as(as(plan, Limit.class).child(), Filter.class);
        RLike rlike = as(filter.condition(), RLike.class);
        assertEquals("Anna.*", rlike.pattern().asJavaRegex());
    }

    /**
     * EVAL propagation: PropagateEvalFoldables folds the literal "Anna*" from the EVAL back into
     * the LIKE pattern before the regex-resolution rule fires. This is the key case that the
     * analyzer-only approach could not handle: a pattern arriving via an EVAL alias should work
     * identically to an inline literal.
     * <p>
     * The Eval stays above the Limit in the optimized plan because x is part of the output
     * (no KEEP to exclude it), and the Filter is pushed below Limit.
     */
    public void testLikeEvalPropagatedConstant() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | eval x = \"Anna*\" | where first_name like x"));
        // Eval → Limit → Filter → EsRelation (Eval stays because x is in the output)
        var filter = as(as(as(plan, Eval.class).child(), Limit.class).child(), Filter.class);
        StartsWith startsWith = as(filter.condition(), StartsWith.class);
        assertEquals("Anna", BytesRefs.toString(as(startsWith.prefix(), Literal.class).value()));
    }

    /**
     * Same as {@link #testLikeEvalPropagatedConstant} for RLIKE.
     */
    public void testRLikeEvalPropagatedConstant() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | eval x = \"Anna.*\" | where first_name rlike x"));
        var filter = as(as(as(plan, Eval.class).child(), Limit.class).child(), Filter.class);
        RLike rlike = as(filter.condition(), RLike.class);
        assertEquals("Anna.*", rlike.pattern().asJavaRegex());
    }

    /**
     * EVAL with a CONCAT that folds: the optimizer first evaluates CONCAT, then propagates and
     * converts the DeferredRegexExpression, decomposing the prefix pattern into a {@link StartsWith}.
     */
    public void testLikeEvalPropagatedConcat() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | eval x = concat(\"Anna\", \"*\") | where first_name like x"));
        var filter = as(as(as(plan, Eval.class).child(), Limit.class).child(), Filter.class);
        StartsWith startsWith = as(filter.condition(), StartsWith.class);
        assertEquals("Anna", BytesRefs.toString(as(startsWith.prefix(), Literal.class).value()));
    }

    /**
     * Same as {@link #testLikeEvalPropagatedConcat} for RLIKE.
     */
    public void testRLikeEvalPropagatedConcat() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | eval x = concat(\"Anna\", \".*\") | where first_name rlike x"));
        var filter = as(as(as(plan, Eval.class).child(), Limit.class).child(), Filter.class);
        RLike rlike = as(filter.condition(), RLike.class);
        assertEquals("Anna.*", rlike.pattern().asJavaRegex());
    }

    /**
     * Multi-level EVAL chain: PropagateEvalFoldables must propagate through two EVAL steps.
     * First {@code suffix = ".*"} is substituted into {@code p = CONCAT("Eber", suffix)}, making
     * p a foldable CONCAT, which is then substituted into the RLIKE pattern and resolved.
     * CombineEvals merges both EVAL nodes into one, so the plan root is a single merged Eval.
     */
    public void testRLikeMultiLevelEvalChain() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(
            defaultAnalyzer().query("from test | eval suffix = \".*\" | eval p = concat(\"Eber\", suffix) | where first_name rlike p")
        );
        // CombineEvals merges both EVAL nodes into one; plan shape mirrors the single-EVAL case
        var eval = as(plan, Eval.class);
        var filter = as(as(eval.child(), Limit.class).child(), Filter.class);
        RLike rlike = as(filter.condition(), RLike.class);
        assertEquals("Eber.*", rlike.pattern().asJavaRegex());
    }

    /**
     * Same as {@link #testRLikeMultiLevelEvalChain} for LIKE.
     */
    public void testLikeMultiLevelEvalChain() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(
            defaultAnalyzer().query("from test | eval suffix = \"*\" | eval p = concat(\"Eber\", suffix) | where first_name like p")
        );
        var eval = as(plan, Eval.class);
        var filter = as(as(eval.child(), Limit.class).child(), Filter.class);
        StartsWith startsWith = as(filter.condition(), StartsWith.class);
        assertEquals("Eber", BytesRefs.toString(as(startsWith.prefix(), Literal.class).value()));
    }

    /**
     * EVAL with a matchesAll pattern ("*") should produce IsNotNull, same as the inline case.
     * ReplaceDeferredRegex handles this directly after propagation.
     */
    public void testLikeEvalPropagatedMatchesAll() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | eval p = \"*\" | where first_name like p"));
        var outerEval = as(plan, Eval.class);
        var filter = as(as(outerEval.child(), Limit.class).child(), Filter.class);
        as(filter.condition(), IsNotNull.class);
    }

    /**
     * EVAL with an exactMatch pattern (no wildcards) should produce Equals, same as the inline case.
     */
    public void testLikeEvalPropagatedExactMatch() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | eval p = \"Eber\" | where first_name like p"));
        var outerEval = as(plan, Eval.class);
        var filter = as(as(outerEval.child(), Limit.class).child(), Filter.class);
        as(filter.condition(), Equals.class);
    }

    /**
     * Non-foldable pattern (a field reference) must be rejected at post-optimization verification
     * with an error indicating the argument must be a constant.
     */
    public void testLikeNonFoldablePatternReportsError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name like last_name"));
        assertThat(err, containsString("[LIKE] pattern must be a constant, received [last_name]"));
    }

    /**
     * Non-foldable pattern (a field reference) must be rejected at post-optimization verification for RLIKE.
     */
    public void testRLikeNonFoldablePatternReportsError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name rlike last_name"));
        assertThat(err, containsString("[RLIKE] pattern must be a constant, received [last_name]"));
    }

    /**
     * A pattern that folds to a non-string type (integer) must be rejected at post-optimization
     * verification with a type error.
     */
    public void testLikeIntegerPatternReportsTypeError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name like 12"));
        assertThat(err, containsString("[LIKE] pattern must be a string"));
    }

    /**
     * A foldable arithmetic expression that yields a non-string constant (1 + 2 = 3) is rejected
     * the same way as a bare integer literal.
     */
    public void testLikeFoldedIntegerPatternReportsTypeError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name like (1 + 2)"));
        assertThat(err, containsString("[LIKE] pattern must be a string"));
    }

    /**
     * Same as {@link #testLikeIntegerPatternReportsTypeError} for RLIKE.
     */
    public void testRLikeIntegerPatternReportsTypeError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name rlike 12"));
        assertThat(err, containsString("[RLIKE] pattern must be a string"));
    }

    /**
     * A null-valued keyword pattern (e.g. via {@code null::keyword}) must produce a clear user error,
     * not an internal crash. The pattern passes type and foldability checks but folds to null,
     * so the null guard in {@code postOptimizationVerification} must catch it.
     */
    public void testLikeNullPatternReportsError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | eval p = null::keyword | where first_name like p"));
        assertThat(err, containsString("[LIKE] pattern must not be null"));
    }

    /**
     * Same as {@link #testLikeNullPatternReportsError} for RLIKE.
     */
    public void testRLikeNullPatternReportsError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | eval p = null::keyword | where first_name rlike p"));
        assertThat(err, containsString("[RLIKE] pattern must not be null"));
    }

    /**
     * A bare {@code null} literal (DataType.NULL) must be rejected because it is not a string type,
     * not because it is null. This is the simplest null path: {@code WHERE field LIKE null}.
     */
    public void testLikeNullLiteralReportsTypeError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name like null"));
        assertThat(err, containsString("[LIKE] pattern must be a string"));
    }

    /**
     * Same as {@link #testLikeNullLiteralReportsTypeError} for RLIKE.
     */
    public void testRLikeNullLiteralReportsTypeError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name rlike null"));
        assertThat(err, containsString("[RLIKE] pattern must be a string"));
    }

    /**
     * {@code CONCAT(null, "*")} folds to a null KEYWORD value; the null guard in
     * {@code postOptimizationVerification} must catch it and report a clear error.
     */
    public void testLikeConcatNullPropagatesError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name like concat(null, \"*\")"));
        assertThat(err, containsString("[LIKE] pattern must not be null"));
    }

    /**
     * Same as {@link #testLikeConcatNullPropagatesError} for RLIKE.
     */
    public void testRLikeConcatNullPropagatesError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name rlike concat(null, \".*\")"));
        assertThat(err, containsString("[RLIKE] pattern must not be null"));
    }

    /**
     * An untyped {@code null} via EVAL (DataType.NULL) must be rejected because it is not a string,
     * not because it is null. Symmetric to {@link #testLikeNullLiteralReportsTypeError} but via
     * the EVAL propagation path.
     */
    public void testLikeNullEvalReportsTypeError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | eval p = null | where first_name like p"));
        assertThat(err, containsString("[LIKE] pattern must be a string"));
    }

    /**
     * Same as {@link #testLikeNullEvalReportsTypeError} for RLIKE.
     */
    public void testRLikeNullEvalReportsTypeError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | eval p = null | where first_name rlike p"));
        assertThat(err, containsString("[RLIKE] pattern must be a string"));
    }

    /**
     * RLIKE pattern ".*" via EVAL matches every non-null string; ReplaceDeferredRegex
     * detects {@code matchesAll()} and produces {@link IsNotNull} instead of {@link RLike}.
     * Symmetric to {@link #testLikeEvalPropagatedMatchesAll}.
     */
    public void testRLikeEvalPropagatedMatchesAll() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | eval p = \".*\" | where first_name rlike p"));
        var outerEval = as(plan, Eval.class);
        var filter = as(as(outerEval.child(), Limit.class).child(), Filter.class);
        as(filter.condition(), IsNotNull.class);
    }

    /**
     * RLIKE pattern with no regex metacharacters ("Anna") via EVAL has only one accepted
     * string; ReplaceDeferredRegex detects {@code exactMatch()} and produces {@link Equals}.
     * Symmetric to {@link #testLikeEvalPropagatedExactMatch}.
     */
    public void testRLikeEvalPropagatedExactMatch() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | eval p = \"Anna\" | where first_name rlike p"));
        var outerEval = as(plan, Eval.class);
        var filter = as(as(outerEval.child(), Limit.class).child(), Filter.class);
        as(filter.condition(), Equals.class);
    }

    /**
     * A foldable-but-non-string arithmetic expression used as an RLIKE pattern must be
     * rejected at post-optimization verification. Symmetric to
     * {@link #testLikeFoldedIntegerPatternReportsTypeError}.
     */
    public void testRLikeFoldedIntegerPatternReportsTypeError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name rlike (1 + 2)"));
        assertThat(err, containsString("[RLIKE] pattern must be a string"));
    }

    /**
     * NOT LIKE with a constant expression: the parser wraps the DeferredRegexExpression in
     * Not; ReplaceDeferredRegex descends into it and resolves the inner node normally.
     */
    public void testLikeNotConstantExpression() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | where first_name not like concat(\"Anna\", \"*\")"));
        var filter = as(as(plan, Limit.class).child(), Filter.class);
        Not not = as(filter.condition(), Not.class);
        StartsWith startsWith = as(not.field(), StartsWith.class);
        assertEquals("Anna", BytesRefs.toString(as(startsWith.prefix(), Literal.class).value()));
    }

    /**
     * Same as {@link #testLikeNotConstantExpression} for RLIKE.
     */
    public void testRLikeNotConstantExpression() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | where first_name not rlike concat(\"Anna\", \".*\")"));
        var filter = as(as(plan, Limit.class).child(), Filter.class);
        Not not = as(filter.condition(), Not.class);
        RLike rlike = as(not.field(), RLike.class);
        assertEquals("Anna.*", rlike.pattern().asJavaRegex());
    }

    /**
     * NOT LIKE with a non-foldable pattern (a field reference) must be rejected at
     * post-optimization verification. The {@code Not} wrapper must not prevent the
     * {@code LogicalVerifier} from descending into the inner {@code DeferredRegexExpression}.
     */
    public void testNotLikeNonFoldablePatternReportsError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name not like last_name"));
        assertThat(err, containsString("[LIKE] pattern must be a constant, received [last_name]"));
    }

    /**
     * Same as {@link #testNotLikeNonFoldablePatternReportsError} for RLIKE.
     */
    public void testNotRLikeNonFoldablePatternReportsError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var err = error(defaultAnalyzer().query("from test | where first_name not rlike last_name"));
        assertThat(err, containsString("[RLIKE] pattern must be a constant, received [last_name]"));
    }

    /**
     * A plain text field (no keyword sub-field, i.e. {@code hasExact()} is false) must be
     * accepted with a constant-expression pattern. {@code isStringAndExact} would have rejected
     * it, producing a VerificationException, while the literal-pattern path via
     * {@code WildcardLike} would accept it via {@code isString}. This test locks in the
     * correct behaviour after the fix to use {@code isString} in
     * {@code DeferredRegexExpression.resolveType()}.
     * {@code gender} in mapping-basic.json is a pure text field with no keyword sub-field.
     */
    public void testLikeConstantExpressionOnTextField() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("from test | where gender like concat(\"M\", \"*\")"));
        var filter = as(as(plan, Limit.class).child(), Filter.class);
        StartsWith startsWith = as(filter.condition(), StartsWith.class);
        assertEquals("M", BytesRefs.toString(as(startsWith.prefix(), Literal.class).value()));
    }

    /**
     * A LIKE pattern that folds to an invalid wildcard escape sequence (e.g. {@code \a}) must raise
     * a clear {@link org.elasticsearch.xpack.esql.parser.ParsingException} rather than leaking an
     * {@code InvalidArgumentException} from the
     * {@link org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern} constructor.
     */
    public void testLikeInvalidWildcardEscapeReportsError() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        // concat("pre", "\\a") folds to "pre\a"; the \a escape is invalid in wildcard syntax
        var plan = defaultAnalyzer().query("from test | where first_name like concat(\"pre\", \"\\\\a\")");
        var e = expectThrows(org.elasticsearch.xpack.esql.parser.ParsingException.class, () -> optimize(plan));
        assertThat(e.getMessage(), containsString("Invalid pattern for LIKE"));
    }

    public void testLikeAlwaysTrue_AsLocalRelation() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(defaultAnalyzer().query("row abc = \"demo\" | eval filter = concat(\"demo\", \"*\") | where abc like filter"));
        // The filter folds to true and is pruned; the Row source becomes a LocalRelation
        assertFalse(plan.anyMatch(p -> p instanceof Filter));
        assertTrue(plan.anyMatch(p -> p instanceof LocalRelation));
    }

    /**
     * Same as {@link #testLikeAlwaysTrue_AsLocalRelation} for RLIKE.
     */
    public void testRLikeAlwaysTrue_AsLocalRelation() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = optimize(
            defaultAnalyzer().query("row abc = \"demo\" | eval filter = concat(\"demo\", \".*\") | where abc rlike filter")
        );
        assertFalse(plan.anyMatch(p -> p instanceof Filter));
        assertTrue(plan.anyMatch(p -> p instanceof LocalRelation));
    }

    /**
     * Regression test for https://github.com/elastic/elasticsearch/issues/155979 where ip
     * ended up as unresolved in the logical plan optimizations
     */
    public void testOrCidrMatchNotPruned() {
        var testAnalyzer = analyzer().addIndex("hosts", "mapping-hosts.json");
        optimize(testAnalyzer.query("""
            FROM hosts
            | EVAL ip = CASE(CIDR_MATCH(ip0, "10.0.0.0/8") OR ip0 == "127.0.0.1"::ip, TO_STRING(ip0), null)
            """));
    }

    /**
     * Regression test for https://github.com/elastic/elasticsearch/issues/155979 where ip
     * disappeared from the plan in the logical optimizations
     */
    public void testOrCidrMatchNotPruned2() {
        var testAnalyzer = analyzer().addIndex("hosts", "mapping-hosts.json");
        optimize(testAnalyzer.query("""
            FROM hosts
            | EVAL ip = CASE(CIDR_MATCH(ip0, "10.0.0.0/8") OR ip0 == "127.0.0.1"::ip, TO_STRING(ip0), null),
                   field = CASE(ip IS NOT NULL, "a", "b")
            | STATS count = COUNT(*) BY field
            """));
    }

    public void testOrCidrMatchWithInNotPruned() {
        var testAnalyzer = analyzer().addIndex("hosts", "mapping-hosts.json");
        optimize(testAnalyzer.query("""
            FROM hosts
            | EVAL ip = CASE(CIDR_MATCH(ip0, "10.0.0.0/8") OR ip0 IN ("127.0.0.1"::ip, "192.168.1.1"::ip), TO_STRING(ip0), null)
            """));
    }

    public void testOrCidrMatchWithInNotPruned2() {
        var testAnalyzer = analyzer().addIndex("hosts", "mapping-hosts.json");
        optimize(testAnalyzer.query("""
            FROM hosts
            | EVAL ip = CASE(CIDR_MATCH(ip0, "10.0.0.0/8") OR ip0 IN ("127.0.0.1"::ip, "192.168.1.1"::ip), TO_STRING(ip0), null),
                   field = CASE(ip IS NOT NULL, "a", "b")
            | STATS count = COUNT(*) BY field
            """));
    }

    public void testOrCidrMatchWithMixedTypeInNotPruned() {
        var testAnalyzer = analyzer().addIndex("hosts", "mapping-hosts.json");
        optimize(testAnalyzer.query("""
            FROM hosts
            | EVAL ip = CASE(CIDR_MATCH(ip0, "10.0.0.0/8") OR ip0 IN ("127.0.0.1"::ip, "192.168.1.1"), TO_STRING(ip0), null)
            """));
    }

    public void testIpInWithoutCidrMatchNotPruned() {
        var testAnalyzer = analyzer().addIndex("hosts", "mapping-hosts.json");
        optimize(testAnalyzer.query("""
            FROM hosts
            | EVAL ip = CASE(ip0 IN ("127.0.0.1"::ip, "192.168.1.1"::ip), TO_STRING(ip0), null),
                   field = CASE(ip IS NOT NULL, "a", "b")
            | STATS count = COUNT(*) BY field
            """));
    }

    public void testIpEqualityAndInCombinedWithCidrMatchNotPruned() {
        var testAnalyzer = analyzer().addIndex("hosts", "mapping-hosts.json");
        optimize(testAnalyzer.query("""
            FROM hosts
            | EVAL ip = CASE(
                CIDR_MATCH(ip0, "10.0.0.0/8") OR ip0 == "127.0.0.1"::ip OR ip0 IN ("192.168.1.1"::ip, "172.16.0.1"::ip),
                TO_STRING(ip0), null),
                   field = CASE(ip IS NOT NULL, "a", "b")
            | STATS count = COUNT(*) BY field
            """));
    }
}
