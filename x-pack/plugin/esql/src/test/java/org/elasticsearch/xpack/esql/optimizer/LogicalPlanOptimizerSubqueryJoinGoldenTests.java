/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceSubqueryJoinWithHashJoin;
import org.elasticsearch.xpack.esql.parser.EsqlConfig;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.junit.Before;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;

/**
 * Captures the analyzed and logically optimized plans of {@code LEFT OUTER JOIN} and {@code INNER JOIN} on a subquery. The optimized
 * plan has the {@link HashJoin} that {@link ReplaceSubqueryJoinWithHashJoin} replaces the {@link SubqueryJoin} with. The tests about
 * where the {@link HashJoin} runs, on the coordinator or on the data nodes, capture the physical plans too.
 */
public class LogicalPlanOptimizerSubqueryJoinGoldenTests extends GoldenTestCase {

    private static final EnumSet<Stage> STAGES = EnumSet.of(Stage.ANALYSIS, Stage.LOGICAL_OPTIMIZATION);

    private static final EnumSet<Stage> PHYSICAL_STAGES = EnumSet.of(
        Stage.ANALYSIS,
        Stage.LOGICAL_OPTIMIZATION,
        Stage.PHYSICAL_OPTIMIZATION,
        Stage.LOCAL_PHYSICAL_OPTIMIZATION
    );

    /**
     * The plan after the session gives the {@link HashJoin} the subquery's result, which the earlier plans don't depend on. It shows
     * the filter on the keys where it lands. The index answers it as a {@code terms} query, which
     * {@link #testInnerJoinFiltersLeftIndexOnSubqueryKeys} shows once.
     */
    private static final EnumSet<Stage> KEY_FILTER_STAGES = EnumSet.of(Stage.PHYSICAL_OPTIMIZATION);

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

    /**
     * The optimized {@link HashJoin} shows where it may run, which depends on whether every node supports
     * {@link #HASH_JOIN_ON_DATA_NODES}, so the tests only cover the versions from there on.
     */
    @Override
    protected void runGoldenTest(String esqlQuery, EnumSet<Stage> stages, String... nestedPath) {
        builder(esqlQuery).stages(stages).nestedPath(nestedPath).since(HASH_JOIN_ON_DATA_NODES).run();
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
        runGoldenTest(JOIN_LANGUAGES, STAGES);
    }

    public void testResolvesMultipleKeysPairwise() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages, language_name = first_name
            | LEFT OUTER JOIN (FROM languages) ON language_code, language_name
            """, STAGES);
    }

    /**
     * Without a {@code Project} or an {@code Aggregate} of its own, a data node running the subquery could reduce its fields to
     * {@code _doc}, so the analyzer pins its output.
     */
    public void testPinsSubqueryOutput() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | WHERE language_code > 1) ON language_code
            """, STAGES);
    }

    /**
     * {@code INLINE STATS} holds an {@code Aggregate}, but the subquery's columns pass through it, so its output is pinned as well.
     */
    public void testPinsInlineStatsSubqueryOutput() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | INLINE STATS c = COUNT(*) BY language_code) ON language_code
            """, STAGES);
    }

    public void testDoesNotPinSubqueryWithItsOwnKeep() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | KEEP language_code, language_name) ON language_code
            """, STAGES);
    }

    public void testDoesNotPinSubqueryWithItsOwnStats() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | STATS c = COUNT(*) BY language_code) ON language_code
            """, STAGES);
    }

    /**
     * The subquery's columns come from its result, not from an index the main query reads, so they are references. The join key
     * keeps the left side's attribute, and a subquery column shadows a left column of the same name.
     */
    public void testSubqueryColumnsAreReferences() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages, language_name = first_name
            | KEEP emp_no, language_code, language_name
            | LEFT OUTER JOIN (FROM languages) ON language_code
            """, STAGES);
    }

    public void testNestedJoin() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (
                FROM languages
                | LEFT OUTER JOIN (FROM languages | EVAL x = 1 | KEEP language_code, x) ON language_code
              ) ON language_code
            """, STAGES);
    }

    // -- logical optimization --

    /**
     * A filter on a subquery column rejects the left rows that found no match, which have {@code null} in every subquery column. So
     * the join becomes an {@code INNER} join and the filter moves into the subquery, where it reads the subquery's field and can be
     * pushed down to Lucene.
     */
    public void testFilterOnSubqueryColumnTurnsJoinIntoInnerJoin() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | WHERE language_name == "English"
            """, STAGES);
    }

    /**
     * A filter that keeps the left rows without a match stays above the join, which stays a {@code LEFT OUTER} join. As for
     * {@code LOOKUP JOIN}, no copy goes into the subquery: a copy would drop French, and the employees who speak French would then
     * have {@code null} in {@code language_name} and pass the filter.
     */
    public void testNullAcceptingFilterOnSubqueryColumnStaysAboveJoin() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | WHERE language_name IS NULL OR language_name == "English"
            """, STAGES);
    }

    /**
     * Once one filter turns the join into an {@code INNER} join, every filter on subquery columns moves into the subquery, even one
     * that would keep the rows without a match. A filter on columns of both sides stays above the join.
     */
    public void testAllSubqueryFiltersMoveOnceJoinIsInner() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | WHERE language_name != "German"
              AND (language_name IS NULL OR language_name < "S")
              AND first_name != language_name
            """, STAGES);
    }

    /**
     * Above the join, the subquery's {@code _score} is a reference that no search there adds to, so a filter on it moves into the
     * subquery like any other. Inside, it reads the subquery's {@code _score} again and runs after the subquery's search, as above
     * the join.
     */
    public void testFilterOnSubqueryScoreMovesIntoSubquery() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (
                FROM languages METADATA _score
                | WHERE MATCH(language_name, "French")
                | KEEP language_code, language_name, _score
              ) ON language_code
            | WHERE _score > 0
            """, STAGES);
    }

    /**
     * Kept a {@code LEFT OUTER} join, the join would leave the {@code SORT} before it unbounded: the {@code WHERE} between the join
     * and the {@code LIMIT} keeps the {@code LIMIT} from being copied below the join, so the query would fail. Turned into an
     * {@code INNER} join, the join lets the {@code SORT} move above it, as for a join written as {@code INNER}, and the {@code LIMIT}
     * bounds it.
     */
    public void testSortBeforeJoinMovesAboveItOnceJoinIsInner() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | SORT emp_no
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | WHERE language_name == "English"
            | LIMIT 10
            """, STAGES);
    }

    /**
     * Moved into a {@code ROW} subquery, the filter folds against the row's constants and disappears. The {@code INNER} join that
     * replaced the {@code LEFT OUTER} one still drops the left rows without a match, as the filter did.
     */
    public void testFilterMovedIntoRowSubqueryFolds() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (ROW language_code = 1, language_name = "English") ON language_code
            | WHERE language_name == "English"
            """, STAGES);
    }

    public void testFilterOnLeftColumnIsPushedBelowJoin() {
        runGoldenTest(JOIN_LANGUAGES + "| WHERE emp_no > 10", STAGES);
    }

    /**
     * A row without a match gets null for the subquery's columns, so a constant the subquery defines must not replace its column
     * above the join. Folding {@code flag} to {@code true} would turn the filter into {@code false} and drop every row.
     */
    public void testSubqueryConstantIsNotFoldedAboveJoin() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | EVAL flag = true) ON language_code
            | WHERE flag IS NULL
            """, STAGES);
    }

    /**
     * For the same reason, a sort on such a column is kept: the rows without a match sort apart from the others.
     */
    public void testSortOnSubqueryConstantIsKept() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | EVAL flag = true) ON language_code
            | SORT flag
            | LIMIT 10
            """, PHYSICAL_STAGES);
    }

    /**
     * The subquery's constants still fold inside the subquery. A {@code ROW} becomes a {@link LocalRelation} only once
     * {@code b = a + 1} is folded.
     */
    public void testSubqueryConstantsFoldInsideSubquery() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (ROW language_code = 1, a = 1, b = a + 1) ON language_code
            """, STAGES);
    }

    /**
     * A {@code LIMIT} after the join is copied to the left side only: limiting the subquery would drop matches.
     */
    public void testLimitIsNotPushedIntoSubquery() {
        runGoldenTest(JOIN_LANGUAGES + "| LIMIT 10", PHYSICAL_STAGES);
    }

    /**
     * Moving a {@code RENAME} past the join needs an {@code Eval} when the renamed column is shadowed by a subquery column. The
     * rebuilt join must still be a {@link SubqueryJoin}, not a plain {@link Join}.
     */
    public void testProjectMovedPastJoinKeepsSubqueryJoin() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | RENAME first_name AS name
            | LEFT OUTER JOIN (FROM languages | EVAL first_name = language_name | KEEP language_code, first_name) ON language_code
            | KEEP emp_no, name, first_name
            """, STAGES);
    }

    /**
     * The join reads its subquery into a hash table, so a {@code SORT} in the subquery is dropped rather than rejected as an
     * unbounded sort.
     */
    public void testUnboundedSortInSubqueryIsDropped() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | SORT language_name) ON language_code
            """, STAGES);
    }

    /**
     * A {@code SORT} with a {@code LIMIT} decides which rows the subquery returns, so it stays.
     */
    public void testSortWithLimitInSubqueryIsKept() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | SORT language_name | LIMIT 2) ON language_code
            """, STAGES);
    }

    /**
     * The join copies the subquery's columns with {@code Block#lookup}, which some block types do not implement. The check runs after
     * optimization, so a column that nothing reads after the join is pruned instead of rejected.
     */
    public void testPayloadTypeWithoutLookupIsPruned() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (ROW language_code = 1, m = TO_AGGREGATE_METRIC_DOUBLE(1)) ON language_code
            | DROP m
            """, STAGES);
    }

    /**
     * A null left key matches nothing, so the join is replaced with nulls for the subquery's columns. Columns of the same type share
     * one null through an {@code Alias}, which the join's output must keep.
     */
    public void testNullKeyReplacesJoinWithNulls() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = null
            | LEFT OUTER JOIN (FROM languages | EVAL other_name = language_name) ON language_code
            """, STAGES);
    }

    // -- replacement with a hash join --

    /**
     * Keys are hashed as stored, so numeric keys of different types are cast to their common type: here the left key, an
     * {@code integer}, to the subquery's {@code long}. The cast key is only for the join, which keeps the left side's own.
     */
    public void testCastsLeftKeyToCommonType() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | EVAL language_code = TO_LONG(language_code)) ON language_code
            """, STAGES);
    }

    /**
     * Here the subquery's key is cast, to the left key's {@code double}. The subquery's own key is dropped, since the join's output
     * doesn't have it.
     */
    public void testCastsSubqueryKeyToCommonType() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = TO_DOUBLE(languages)
            | LEFT OUTER JOIN (FROM languages) ON language_code
            """, STAGES);
    }

    /**
     * The optimizer replaces the left key with the field it is an alias of, {@code languages}, which is also the name of a subquery
     * column. The join can match on the left {@code languages} and return the subquery's {@code languages} without copying the key.
     */
    public void testSubqueryColumnShadowsLeftKeyAfterAliasResolution() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | EVAL languages = language_name) ON language_code
            | KEEP emp_no, languages
            """, STAGES);
    }

    /**
     * Both keys become the field {@code languages}, cast once to {@code long} and once to {@code double}. Each cast gets a column
     * named after the key's position.
     */
    public void testKeysOverTheSameFieldGetTheirOwnColumns() {
        runGoldenTest("""
            FROM employees
            | EVAL a = languages, b = languages
            | LEFT OUTER JOIN (
                FROM languages
                | EVAL a = TO_LONG(language_code), b = TO_DOUBLE(language_code)
                | KEEP a, b, language_name
              ) ON a, b
            | KEEP emp_no, language_name
            """, STAGES);
    }

    /**
     * The join's left side only produces the columns that are read after it, and the keys.
     */
    public void testLeftSideSendsOnlyColumnsReadAfterJoin() {
        runGoldenTest(JOIN_LANGUAGES + "| KEEP emp_no, language_name", PHYSICAL_STAGES);
    }

    /**
     * When nothing reads a column after the join, it keeps one, so that its pages still count their rows.
     */
    public void testJoinKeepsOneColumnWhenNoneIsRead() {
        runGoldenTest(JOIN_LANGUAGES + "| STATS c = COUNT(*)", PHYSICAL_STAGES);
    }

    /**
     * The same when the left key is cast: the column kept is the key, not the cast that the hash join reads.
     */
    public void testJoinKeepsCastKeyWhenNoneIsRead() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | EVAL language_code = TO_LONG(language_code)) ON language_code
            | STATS c = COUNT(*)
            """, PHYSICAL_STAGES);
    }

    /**
     * A full-text function on a left column is pushed below the join, to the data nodes.
     */
    public void testFullTextFunctionOnLeftColumnIsPushedBelowJoin() {
        runGoldenTest(JOIN_LANGUAGES + "| WHERE MATCH(first_name, \"Anna\")", PHYSICAL_STAGES);
    }

    /**
     * A branch of a {@code UNION ALL} lines up with the others by position, so the join in it keeps the columns the branch returns.
     */
    public void testJoinInUnionAllBranchKeepsBranchColumns() {
        runGoldenTest("""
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
            """, PHYSICAL_STAGES);
    }

    /**
     * Below {@code INLINE STATS}, the left side only sends the columns read after the join too. The stub of {@code INLINE STATS}
     * lists every column of its input, but doesn't read them: it is replaced with the input itself.
     */
    public void testJoinBelowInlineStatsSendsOnlyColumnsReadAfterIt() {
        runGoldenTest(JOIN_LANGUAGES + "| INLINE STATS c = COUNT(*) BY language_name | KEEP emp_no, c", STAGES);
    }

    // -- physical planning --

    /**
     * With no limit below the join, the left side stays on the data nodes and the join runs there, before the aggregation. Before
     * {@link #HASH_JOIN_ON_DATA_NODES} the join runs on the coordinator, over the left side's rows brought there by an exchange.
     */
    public void testJoinBelowStatsRunsOnDataNodes() {
        builder(JOIN_LANGUAGES + "| STATS c = COUNT(*) BY language_name").stages(PHYSICAL_STAGES)
            .expectationChangesAt(HASH_JOIN_ON_DATA_NODES)
            .run();
    }

    // -- INNER JOIN --

    public void testInnerJoinIsReplacedWithInnerHashJoin() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            """, STAGES);
    }

    /**
     * A left row that a filter rejects can't be in the join's output, so the filter is pushed below the join, as for
     * {@code LEFT OUTER JOIN}.
     */
    public void testFilterOnLeftColumnIsPushedBelowInnerJoin() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | WHERE emp_no > 10
            """, STAGES);
    }

    /**
     * Each row of an {@code INNER} join carries the values of the subquery row it matched, so a filter on a subquery column moves
     * into the subquery, even one that would keep rows with {@code null} in that column.
     */
    public void testFilterOnSubqueryColumnIsPushedIntoInnerJoinSubquery() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | WHERE language_name IS NULL OR language_name == "English"
            """, STAGES);
    }

    /**
     * Pushed below the join, a full-text function on a left column reaches the data nodes.
     */
    public void testFullTextFunctionOnLeftColumnIsPushedBelowInnerJoin() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | WHERE MATCH(first_name, "Anna")
            """, PHYSICAL_STAGES);
    }

    /**
     * Unlike for {@code LEFT OUTER JOIN}, a {@code LIMIT} after the join is not copied to the left side: the join drops the left
     * rows without a match, so the first rows of the left side may not be enough.
     */
    public void testLimitIsNotPushedBelowInnerJoin() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | LIMIT 10
            """, STAGES);
    }

    /**
     * Since the {@code LIMIT} is not copied below the join, a {@code SORT} before the join would stay unbounded. It is moved above the
     * join, as for {@code INLINE STATS}, and becomes a {@code TopN} with the {@code LIMIT}.
     */
    public void testSortBeforeInnerJoinIsMovedAboveIt() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | SORT emp_no
            | INNER JOIN (FROM languages) ON language_code
            | LIMIT 10
            """, STAGES);
    }

    /**
     * The subquery's {@code language_name} replaces the left one that the {@code SORT} reads, so the sort moves above the join on a
     * copy of the left column, which is dropped after it.
     */
    public void testSortOnColumnShadowedBySubqueryIsMovedAboveInnerJoin() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages, language_name = first_name
            | SORT language_name
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            | LIMIT 10
            """, STAGES);
    }

    // -- INNER JOIN filtering its left side on the subquery's keys --

    /**
     * Once the subquery has run, an {@code INNER JOIN} filters the index its left side reads on the keys the subquery returned, so a
     * data node reads only the rows that can match, with a {@code terms} query. The key here is a copy of the {@code languages} field,
     * so the filter is on the field.
     */
    public void testInnerJoinFiltersLeftIndexOnSubqueryKeys() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            """).stages(EnumSet.of(Stage.PHYSICAL_OPTIMIZATION, Stage.LOCAL_PHYSICAL_OPTIMIZATION))
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * The filter goes in the one that a {@code WHERE} on a left column put above the index.
     */
    public void testInnerJoinKeyFilterJoinsFilterOnLeftColumn() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | WHERE emp_no > 10010
            | KEEP emp_no, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * Each key gets a filter of its own, on the values the subquery returned for it.
     */
    public void testInnerJoinFiltersLeftIndexOnEachKey() {
        builder("""
            FROM employees
            | EVAL language_code = languages, language_name = first_name
            | INNER JOIN (FROM languages) ON language_code, language_name
            | KEEP emp_no
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("Georgi")), List.of(3, new BytesRef("Bezalel"))))
            .run();
    }

    /**
     * A null key matches nothing, so the filter leaves it out, and lists a repeated key once.
     */
    public void testInnerJoinKeyFilterSkipsNullAndRepeatedKeys() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(
                List.of(
                    List.of(1, new BytesRef("English")),
                    Arrays.asList(null, new BytesRef("Unknown")),
                    List.of(1, new BytesRef("British English")),
                    List.of(3, new BytesRef("Spanish"))
                )
            )
            .run();
    }

    /**
     * Past 100 keys, the default most an {@code IN} subquery keeps as a list of values, there is no filter.
     */
    public void testInnerJoinWithManyKeysDoesNotFilterLeftIndex() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(IntStream.rangeClosed(1, 101).mapToObj(code -> List.<Object>of(code, new BytesRef("language"))).toList())
            .run();
    }

    /**
     * A {@code LEFT OUTER JOIN} keeps the left rows without a match, so it doesn't filter its left side. The {@code STATS} keeps the
     * default {@code LIMIT} above the join, where it doesn't stop the join from running on the data nodes.
     */
    public void testLeftOuterJoinDoesNotFilterLeftIndex() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | STATS c = COUNT(*) BY language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * A left key cast to the subquery key's {@code long} isn't a field of the index, so there is no filter.
     */
    public void testInnerJoinOnCastKeyDoesNotFilterLeftIndex() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages | EVAL language_code = TO_LONG(language_code)) ON language_code
            | KEEP emp_no, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(new BytesRef("English"), 1L), List.of(new BytesRef("Spanish"), 3L)))
            .run();
    }

    /**
     * After a {@code LIMIT}, the left side doesn't read the index directly, and the join runs on the coordinator, so there is no
     * filter.
     */
    public void testInnerJoinAfterLimitDoesNotFilterLeftIndex() {
        builder("""
            FROM employees
            | LIMIT 10
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * A filter doesn't go below a {@code STATS}, even one grouped by the key, so the index the {@code STATS} reads gets none.
     */
    public void testInnerJoinAfterStatsByKeyDoesNotFilterLeftIndex() {
        builder("""
            FROM employees
            | STATS c = COUNT(*) BY language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | KEEP c, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * The filter goes below a {@code DISSECT} of another field, down to the index, as a {@code WHERE} on the key would.
     */
    public void testInnerJoinAfterDissectFiltersLeftIndex() {
        builder("""
            FROM employees
            | DISSECT first_name "%{initial}"
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, initial, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * The filter goes below an {@code MV_EXPAND} of another field, down to the index.
     */
    public void testInnerJoinAfterMvExpandOfOtherFieldFiltersLeftIndex() {
        builder("""
            FROM employees
            | MV_EXPAND job_positions
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, job_positions, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * An {@code MV_EXPAND} of the key keeps the filter above it, where the index can't answer it, so the index gets none.
     */
    public void testInnerJoinAfterMvExpandOfKeyDoesNotFilterLeftIndex() {
        builder("""
            FROM employees
            | MV_EXPAND languages
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * The filter goes below a {@code LOOKUP JOIN} on the same key, down to the index.
     */
    public void testInnerJoinAfterLookupJoinFiltersLeftIndex() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * The subquery's result never leaves the coordinating cluster, so a left side that reads a remote cluster isn't filtered on it.
     */
    public void testInnerJoinWithRemoteLeftSideDoesNotFilterLeftIndex() {
        builder("""
            FROM employees,remote:employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | STATS c = COUNT(*) BY language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * A filter on a subquery column turns a {@code LEFT OUTER JOIN} into an {@code INNER JOIN}, which then filters its left index as
     * one written as an {@code INNER JOIN} does.
     */
    public void testLeftOuterJoinTurnedInnerFiltersLeftIndex() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | WHERE language_name == "English"
            | KEEP emp_no, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English"))))
            .run();
    }

    /**
     * A key that an {@code EVAL} computes keeps the filter above the {@code EVAL}, where the index can't answer it, so the index gets
     * none.
     */
    public void testInnerJoinOnComputedKeyDoesNotFilterLeftIndex() {
        builder("""
            FROM employees
            | EVAL language_code = languages * 2
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(2, new BytesRef("English")), List.of(6, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * A key read from the lookup index of a {@code LOOKUP JOIN} filters neither index: the left index doesn't hold the key, and a
     * lookup index is read one key at a time, not by a {@code terms} query.
     */
    public void testInnerJoinOnLookupFieldDoesNotFilterEitherIndex() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | INNER JOIN (FROM languages | KEEP language_name) ON language_name
            | KEEP emp_no, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(new BytesRef("English")), List.of(new BytesRef("Spanish"))))
            .run();
    }

    /**
     * A subquery that returns only a null key gets no filter: a null key matches nothing, and the index doesn't answer an empty
     * {@code terms} query.
     */
    public void testInnerJoinWithOnlyNullKeyDoesNotFilterLeftIndex() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            """).stages(KEY_FILTER_STAGES)
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(Arrays.asList(null, new BytesRef("Unknown"))))
            .run();
    }

    /**
     * The key of the second join is a column of the first join's subquery, so its filter goes into that subquery. That subquery runs
     * first, before the second join's subquery has returned its keys, and drops the filter. The left index gets only the first join's
     * filter.
     */
    public void testInnerJoinOnKeyFromEarlierSubqueryFiltersOnlyLeftIndex() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            | INNER JOIN (FROM languages | RENAME language_code AS code) ON language_name
            | KEEP emp_no, language_name, code
            """).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION, Stage.PHYSICAL_OPTIMIZATION))
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * After a {@code UNION ALL}, the filter goes into each branch. The branch that reads the key as a field filters its index, and
     * the branch that computes the key doesn't.
     */
    public void testInnerJoinAfterUnionAllFiltersBranchThatReadsKey() {
        builder("""
            FROM
              (FROM employees | EVAL language_code = languages | KEEP emp_no, language_code),
              (FROM employees | EVAL language_code = languages * 2 | KEEP emp_no, language_code)
            | INNER JOIN (FROM languages) ON language_code
            | KEEP emp_no, language_name
            """).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION, Stage.PHYSICAL_OPTIMIZATION))
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * A join in a branch of a {@code FORK} filters the index that branch reads.
     */
    public void testInnerJoinInForkBranchFiltersLeftIndex() {
        builder("""
            FROM employees
            | EVAL language_code = languages
            | FORK (INNER JOIN (FROM languages) ON language_code | KEEP emp_no, language_name) (WHERE emp_no < 10010 | KEEP emp_no)
            """).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION, Stage.PHYSICAL_OPTIMIZATION))
            .since(HASH_JOIN_ON_DATA_NODES)
            .hashJoinBuildSide(List.of(List.of(1, new BytesRef("English")), List.of(3, new BytesRef("Spanish"))))
            .run();
    }

    /**
     * An {@code INNER JOIN} whose left side is empty is replaced with an empty result. The filter put on that side doesn't keep the
     * join, nor does the optimizer keep putting it back.
     */
    public void testInnerJoinOnEmptyLeftSideIsPruned() {
        runGoldenTest("""
            FROM employees
            | WHERE false
            | EVAL language_code = languages
            | INNER JOIN (FROM languages) ON language_code
            """, STAGES);
    }

    // -- full-text functions on subquery columns --

    /**
     * A conversion that changes how the values match searches the converted values, row by row, as it does for a field of a
     * {@code LOOKUP JOIN}. The search stays in a filter above the join instead of being pushed down to Lucene.
     */
    public void testFullTextFunctionOnConvertedSubqueryColumn() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | WHERE MATCH(TO_TEXT(language_name), "French")
            """, PHYSICAL_STAGES);
    }

    /**
     * Even when the join drops unmatched rows, the runtime search belongs to the main query: moving it into the subquery would
     * lose its contribution to the main query's {@code _score}.
     */
    public void testFullTextFunctionOnConvertedSubqueryColumnStaysAboveInnerJoin() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | WHERE MATCH(TO_TEXT(language_name), "French") AND language_name != "German"
            """, PHYSICAL_STAGES);
    }

    /**
     * The search on the converted subquery column stays above the join and adds to the main query's {@code _score} there, so the
     * {@code _score} filter stays above the join with it to see that score.
     */
    public void testScoreFilterStaysAboveJoinWithSearchOnSubqueryColumn() {
        runGoldenTest("""
            FROM employees METADATA _score
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | WHERE MATCH(TO_TEXT(language_name), "French") AND _score > 0
            """, STAGES);
    }

    /**
     * A column that {@code FILLNULL} fills holds computed values, which are searched row by row as well.
     */
    public void testFullTextFunctionOnFilledSubqueryColumn() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | FILLNULL "none" ON language_name
            | WHERE MATCH(language_name, "French")
            """, PHYSICAL_STAGES);
    }

    /**
     * {@code HIGHLIGHT} only analyzes the values of each row, so it accepts a subquery column, as it accepts a field of a
     * {@code LOOKUP JOIN}.
     */
    public void testHighlightOnSubqueryColumn() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | HIGHLIGHT MATCH(language_name, "French") ON language_name
            """, STAGES);
    }

    /**
     * After a {@code UNION ALL}, the column of the last branch decides, as for a field of a {@code LOOKUP JOIN}. Here it is a field
     * of {@code languages}, so the search is of that field. The {@code LIMIT} keeps the search above the merge.
     */
    public void testFullTextFunctionAfterUnionAllOnFieldOfLastBranch() {
        runGoldenTest("""
            FROM
              (FROM employees | EVAL language_code = languages | LEFT OUTER JOIN (FROM languages) ON language_code),
              (FROM languages)
            | SORT language_code
            | LIMIT 5
            | WHERE MATCH(language_name, "French")
            """, STAGES);
    }

    /**
     * Each branch of the {@code FORK} outputs a copy of the subquery column, which is searched row by row, as a copy of a field of a
     * {@code LOOKUP JOIN} is.
     */
    public void testFullTextFunctionAfterForkOnEvalCopyOfSubqueryColumn() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | EVAL l = language_name
            | FORK (WHERE emp_no > 10050 | LIMIT 5) (WHERE emp_no < 10010 | LIMIT 5)
            | WHERE MATCH(l, "French")
            """, STAGES);
    }

    /**
     * Each branch of the {@code FORK} outputs the subquery column as {@code FILLNULL} filled it, which is searched row by row.
     */
    public void testFullTextFunctionAfterForkOnFilledSubqueryColumn() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | FILLNULL "none" ON language_name
            | FORK (WHERE emp_no > 10050 | LIMIT 5) (WHERE emp_no < 10010 | LIMIT 5)
            | WHERE MATCH(language_name, "French")
            """, STAGES);
    }

    // -- remote clusters --

    /**
     * A left side that reads a remote cluster, even alongside local indices, keeps the join on the coordinator, so the subquery's
     * result never leaves the coordinating cluster. The left side's rows come to the coordinator through an exchange, with only the
     * columns read after the join.
     */
    public void testJoinWithRemoteLeftSideRunsOnCoordinator() {
        runGoldenTest("""
            FROM employees,remote:employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | STATS c = COUNT(*) BY language_name
            """, PHYSICAL_STAGES);
    }

    /**
     * The subquery runs on the coordinating cluster, which reads the remote index, so a subquery that reads a remote cluster doesn't
     * change where the join runs: next to the left side's rows, on the data nodes.
     */
    public void testJoinWithRemoteSubqueryRunsOnDataNodes() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM remote:languages) ON language_code
            | STATS c = COUNT(*) BY language_name
            """, STAGES);
    }

    /**
     * Once the first join is a hash join, its subquery is still a query of its own, so the remote index it reads doesn't keep the
     * second join on the coordinator.
     */
    public void testJoinAfterJoinWithRemoteSubqueryRunsOnDataNodes() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM remote:languages | RENAME language_name AS remote_name) ON language_code
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | STATS c = COUNT(*) BY language_name, remote_name
            """, STAGES);
    }

    /**
     * An {@code IN} subquery runs on its own too, so the remote index it reads doesn't keep the join on the coordinator.
     */
    public void testJoinAfterRemoteInSubqueryRunsOnDataNodes() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | WHERE language_code IN (FROM remote:languages | KEEP language_code)
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | STATS c = COUNT(*) BY language_name
            """, STAGES);
    }

    /**
     * A join nested in the subquery runs within the subquery's own query, so its remote left side keeps it on the coordinator, while
     * the outer join, whose left side is local, runs on the data nodes.
     */
    public void testJoinInSubqueryWithRemoteLeftSideRunsOnCoordinator() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (
                FROM remote:languages
                | INNER JOIN (FROM languages | RENAME language_name AS local_name) ON language_code
              ) ON language_code
            | STATS c = COUNT(*) BY language_name, local_name
            """, STAGES);
    }

    /**
     * The join runs on the data nodes when its left side is local, so a remote {@code ENRICH} and a {@code LOOKUP JOIN} can follow
     * it. The {@code STATS} in the subquery runs within the subquery's own query, so it doesn't block them either.
     */
    public void testRemoteCommandsAfterJoinWithRemoteSubquery() {
        runGoldenTest("""
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM remote:languages | STATS c = COUNT(*) BY language_code) ON language_code
            | ENRICH _remote:languages_remote ON language_code
            | LOOKUP JOIN languages_lookup ON language_code
            | KEEP emp_no, c, language_name
            """, STAGES);
    }
}
