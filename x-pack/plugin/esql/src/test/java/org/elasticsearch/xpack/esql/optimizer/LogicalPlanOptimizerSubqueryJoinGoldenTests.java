/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceSubqueryJoinWithHashJoin;
import org.elasticsearch.xpack.esql.parser.EsqlConfig;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.junit.Before;

import java.util.EnumSet;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;

/**
 * Captures the analyzed, optimized and physical plans of {@code LEFT OUTER JOIN} and {@code INNER JOIN} on a subquery. The
 * optimized plan has the {@link HashJoin} that {@link ReplaceSubqueryJoinWithHashJoin} replaces the {@link SubqueryJoin} with. The
 * physical plans show whether the {@link HashJoin} runs on the coordinator or on the data nodes.
 */
public class LogicalPlanOptimizerSubqueryJoinGoldenTests extends GoldenTestCase {

    private static final EnumSet<Stage> LOGICAL_STAGES = EnumSet.of(Stage.ANALYSIS, Stage.LOGICAL_OPTIMIZATION);

    private static final EnumSet<Stage> STAGES = EnumSet.of(
        Stage.ANALYSIS,
        Stage.LOGICAL_OPTIMIZATION,
        Stage.PHYSICAL_OPTIMIZATION,
        Stage.LOCAL_PHYSICAL_OPTIMIZATION
    );

    /**
     * The first version where a data node can run a {@link HashJoin}. The tests cover the versions from here on, and
     * {@link #testJoinBelowStatsRunsOnDataNodes} also covers the coordinator placement before it.
     */
    private static final String HASH_JOIN_ON_DATA_NODES = "esql_hash_join_on_data_nodes";

    private static final String JOIN_LANGUAGES = """
        FROM employees
        | EVAL language_code = languages
        | LEFT OUTER JOIN (FROM languages) ON language_code
        """;

    @ParametersFactory(argumentFormatting = "%1$s")
    public static Iterable<Object[]> parameters() {
        return goldenModes();
    }

    public LogicalPlanOptimizerSubqueryJoinGoldenTests(@Name("mode") String mode) {
        super(mode);
    }

    @Before
    public void checkGrammar() {
        assumeTrue("LEFT OUTER JOIN requires snapshot builds", new EsqlConfig(TEST_FUNCTION_REGISTRY).isDevVersion());
    }

    // -- analysis --

    /**
     * The left key is the left side's attribute and the right key the subquery's.
     */
    public void testResolvesKeysOnEachSide() {
        builder(JOIN_LANGUAGES).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    public void testResolvesMultipleKeysPairwise() {
        builder("""
            FROM employees
            | EVAL language_code = languages, language_name = first_name
            | LEFT OUTER JOIN (FROM languages) ON language_code, language_name
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * Without a {@code Project} or an {@code Aggregate} of its own, a data node running the subquery could reduce its fields to
     * {@code _doc}, so the analyzer pins its output.
     */
    public void testPinsSubqueryOutput() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | WHERE language_code > 1) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * {@code INLINE STATS} holds an {@code Aggregate}, but the subquery's columns pass through it, so its output is pinned as well.
     */
    public void testPinsInlineStatsSubqueryOutput() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | INLINE STATS c = COUNT(*) BY language_code) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    public void testDoesNotPinSubqueryWithItsOwnKeep() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | KEEP language_code, language_name) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    public void testDoesNotPinSubqueryWithItsOwnStats() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | STATS c = COUNT(*) BY language_code) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * The subquery's columns come from its result, not from an index the main query reads, so they are references. The join key
     * keeps the left side's attribute, and a subquery column shadows a left column of the same name.
     */
    public void testSubqueryColumnsAreReferences() {
        builder("""
            FROM employees
            | EVAL language_code = languages, language_name = first_name
            | KEEP emp_no, language_code, language_name
            | LEFT OUTER JOIN (FROM languages) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    public void testNestedJoin() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (
                FROM languages
                | LEFT OUTER JOIN (FROM languages | EVAL x = 1 | KEEP language_code, x) ON language_code
              ) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    // -- logical optimization --

    /**
     * A filter on a subquery column stays above the join: it must still reject the left rows that found no match. Pushing a copy
     * into the subquery as well, as for {@code LOOKUP JOIN}, would never settle: the subquery's own rules move the copy below its
     * projections, so the next pass would push it again.
     */
    public void testFilterOnSubqueryColumnStaysAboveJoin() {
        builder(JOIN_LANGUAGES + "| WHERE language_name == \"English\"").stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    public void testFilterOnLeftColumnIsPushedBelowJoin() {
        builder(JOIN_LANGUAGES + "| WHERE emp_no > 10").stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * A row without a match gets null for the subquery's columns, so a constant the subquery defines must not replace its column
     * above the join. Folding {@code flag} to {@code true} would turn the filter into {@code false} and drop every row.
     */
    public void testSubqueryConstantIsNotFoldedAboveJoin() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | EVAL flag = true) ON language_code
            | WHERE flag IS NULL
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * For the same reason, a sort on such a column is kept: the rows without a match sort apart from the others.
     */
    public void testSortOnSubqueryConstantIsKept() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | EVAL flag = true) ON language_code
            | SORT flag
            | LIMIT 10
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * The subquery's constants still fold inside the subquery. A {@code ROW} becomes a {@link LocalRelation} only once
     * {@code b = a + 1} is folded.
     */
    public void testSubqueryConstantsFoldInsideSubquery() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (ROW language_code = 1, a = 1, b = a + 1) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * A {@code LIMIT} after the join is copied to the left side only: limiting the subquery would drop matches.
     */
    public void testLimitIsNotPushedIntoSubquery() {
        builder(JOIN_LANGUAGES + "| LIMIT 10").stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * Moving a {@code RENAME} past the join needs an {@code Eval} when the renamed column is shadowed by a subquery column. The
     * rebuilt join must still be a {@link SubqueryJoin}, not a plain {@link Join}.
     */
    public void testProjectMovedPastJoinKeepsSubqueryJoin() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | RENAME first_name AS name
            | LEFT OUTER JOIN (FROM languages | EVAL first_name = language_name | KEEP language_code, first_name) ON language_code
            | KEEP emp_no, name, first_name
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * The join reads its subquery into a hash table, so a {@code SORT} in the subquery is dropped rather than rejected as an
     * unbounded sort.
     */
    public void testUnboundedSortInSubqueryIsDropped() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | SORT language_name) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * A {@code SORT} with a {@code LIMIT} decides which rows the subquery returns, so it stays.
     */
    public void testSortWithLimitInSubqueryIsKept() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | SORT language_name | LIMIT 2) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * The join copies the subquery's columns with {@code Block#lookup}, which some block types do not implement. The check runs after
     * optimization, so a column that nothing reads after the join is pruned instead of rejected.
     */
    public void testPayloadTypeWithoutLookupIsPruned() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (ROW language_code = 1, m = TO_AGGREGATE_METRIC_DOUBLE(1)) ON language_code
            | DROP m
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * A null left key matches nothing, so the join is replaced with nulls for the subquery's columns. Columns of the same type share
     * one null through an {@code Alias}, which the join's output must keep.
     */
    public void testNullKeyReplacesJoinWithNulls() {
        builder("""
            FROM employees
            | EVAL language_code = null
            | LEFT OUTER JOIN (FROM languages | EVAL other_name = language_name) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    // -- replacement with a hash join --

    /**
     * Keys are hashed as stored, so numeric keys of different types are cast to their common type: here the left key, an
     * {@code integer}, to the subquery's {@code long}. The cast key is only for the join, which keeps the left side's own.
     */
    public void testCastsLeftKeyToCommonType() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | EVAL language_code = TO_LONG(language_code)) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * Here the subquery's key is cast, to the left key's {@code double}. The subquery's own key is dropped, since the join's output
     * doesn't have it.
     */
    public void testCastsSubqueryKeyToCommonType() {
        builder("""
            FROM employees
            | EVAL language_code = TO_DOUBLE(languages)
            | LEFT OUTER JOIN (FROM languages) ON language_code
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * The optimizer replaces the left key with the field it is an alias of, {@code languages}, which is also the name of a subquery
     * column. The join keeps the subquery's {@code languages}, as for any name but the key's, so the key moves to a column of its own
     * in the hash join, whose own output would keep the key.
     */
    public void testLeftKeyNamedLikeSubqueryColumnGetsItsOwnColumn() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | EVAL languages = language_name) ON language_code
            | KEEP emp_no, languages
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * Both keys become the field {@code languages}, cast once to {@code long} and once to {@code double}. Each cast gets a column
     * named after the key's position.
     */
    public void testKeysOverTheSameFieldGetTheirOwnColumns() {
        builder("""
            FROM employees
            | EVAL a = languages, b = languages
            | LEFT OUTER JOIN (
                FROM languages
                | EVAL a = TO_LONG(language_code), b = TO_DOUBLE(language_code)
                | KEEP a, b, language_name
              ) ON a, b
            | KEEP emp_no, language_name
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * The join's left side only produces the columns that are read after it, and the keys.
     */
    public void testLeftSideSendsOnlyColumnsReadAfterJoin() {
        builder(JOIN_LANGUAGES + "| KEEP emp_no, language_name").stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * When nothing reads a column after the join, it keeps one, so that its pages still count their rows.
     */
    public void testJoinKeepsOneColumnWhenNoneIsRead() {
        builder(JOIN_LANGUAGES + "| STATS c = COUNT(*)").stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * The same when the left key is cast: the column kept is the key, not the cast that the hash join reads.
     */
    public void testJoinKeepsCastKeyWhenNoneIsRead() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | EVAL language_code = TO_LONG(language_code)) ON language_code
            | STATS c = COUNT(*)
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * A full-text function on a left column is pushed below the join, to the data nodes.
     */
    public void testFullTextFunctionOnLeftColumnIsPushedBelowJoin() {
        builder(JOIN_LANGUAGES + "| WHERE MATCH(first_name, \"Anna\")").stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * A branch of a {@code UNION ALL} lines up with the others by position, so the join in it keeps the columns the branch returns.
     */
    public void testJoinInUnionAllBranchKeepsBranchColumns() {
        builder("""
            FROM (
                FROM employees
                | EVAL language_code = languages
                | LEFT OUTER JOIN (FROM languages) ON language_code
                | KEEP emp_no, language_name
              ), (
                FROM employees
                | EVAL language_name = first_name
                | KEEP emp_no, language_name
              )
            | KEEP emp_no
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * Below {@code INLINE STATS}, the left side only sends the columns read after the join too. The stub of {@code INLINE STATS}
     * lists every column of its input, but doesn't read them: it is replaced with the input itself. The physical stages are
     * skipped because the golden runner doesn't run the {@code INLINE STATS} sub-plan, which the physical planner needs.
     */
    public void testJoinBelowInlineStatsSendsOnlyColumnsReadAfterIt() {
        builder(JOIN_LANGUAGES + "| INLINE STATS c = COUNT(*) BY language_name | KEEP emp_no, c").stages(LOGICAL_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .run();
    }

    // -- physical planning --

    /**
     * With no limit below the join, the left side stays on the data nodes and the join runs there, before the aggregation. Before
     * {@link #HASH_JOIN_ON_DATA_NODES} the join runs on the coordinator, over the left side's rows brought there by an exchange.
     */
    public void testJoinBelowStatsRunsOnDataNodes() {
        builder(JOIN_LANGUAGES + "| STATS c = COUNT(*) BY language_name").stages(STAGES)
            .expectationChangesAt(HASH_JOIN_ON_DATA_NODES)
            .run();
    }

    // -- INNER JOIN --

    public void testInnerJoinIsReplacedWithInnerHashJoin() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * A left row that a filter rejects can't be in the join's output, so the filter is pushed below the join, as for
     * {@code LEFT OUTER JOIN}.
     */
    public void testFilterOnLeftColumnIsPushedBelowInnerJoin() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | WHERE emp_no > 10
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * Pushed below the join, a full-text function on a left column reaches the data nodes.
     */
    public void testFullTextFunctionOnLeftColumnIsPushedBelowInnerJoin() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | WHERE MATCH(first_name, "Anna")
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * Unlike for {@code LEFT OUTER JOIN}, a {@code LIMIT} after the join is not copied to the left side: the join drops the left
     * rows without a match, so the first rows of the left side may not be enough.
     */
    public void testLimitIsNotPushedBelowInnerJoin() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | LIMIT 10
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * Since the {@code LIMIT} is not copied below the join, a {@code SORT} before the join would stay unbounded. It is moved above the
     * join, as for {@code INLINE STATS}, and becomes a {@code TopN} with the {@code LIMIT}.
     */
    public void testSortBeforeInnerJoinIsMovedAboveIt() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | SORT emp_no
            | INNER JOIN (FROM languages) ON language_code
            | LIMIT 10
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }

    /**
     * The subquery's {@code language_name} replaces the left one that the {@code SORT} reads, so the sort moves above the join on a
     * copy of the left column, which is dropped after it.
     */
    public void testSortOnColumnShadowedBySubqueryIsMovedAboveInnerJoin() {
        builder("""
            FROM employees
            | EVAL language_code = languages, language_name = first_name
            | SORT language_name
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            | LIMIT 10
            """).stages(STAGES).since(HASH_JOIN_ON_DATA_NODES).run();
    }
}
