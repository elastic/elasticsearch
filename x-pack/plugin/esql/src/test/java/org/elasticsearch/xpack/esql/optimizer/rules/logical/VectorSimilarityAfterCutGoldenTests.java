/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.optimizer.GoldenTestCase;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.EnumSet;

/**
 * Plans of vector similarity functions after a cut: the function runs below the global cut, in the node reduce driver, which
 * reads the vectors of the rows its {@code TopN} keeps.
 */
public class VectorSimilarityAfterCutGoldenTests extends GoldenTestCase {
    private static final QueryPragmas PRAGMAS = new QueryPragmas(
        Settings.builder().put(QueryPragmas.EVALUATE_ON_DATA_NODES.getKey(), true).build()
    );
    private static final EnumSet<Stage> STAGES = EnumSet.of(Stage.LOGICAL_OPTIMIZATION, Stage.NODE_REDUCE);

    @ParametersFactory(argumentFormatting = "%1$s")
    public static Iterable<Object[]> parameters() {
        return goldenModes();
    }

    public VectorSimilarityAfterCutGoldenTests(@Name("mode") String mode) {
        super(mode);
    }

    private void run(String query) {
        builder(query).stages(STAGES).searchStats(new EsqlTestUtils.TestSearchStats()).pragmas(PRAGMAS).run();
    }

    /** The rescoring of the survivors of a sort: each data node scores the rows of its own cut. */
    public void testRescoreAfterASort() {
        run("""
            FROM all_types
            | SORT long DESC
            | LIMIT 100
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | SORT s DESC, long
            | LIMIT 10
            | KEEP long, s
            """);
    }

    /** A plain {@code LIMIT} is a cut too. */
    public void testRescoreAfterALimit() {
        run("""
            FROM all_types
            | LIMIT 100
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | SORT s DESC, long
            | LIMIT 10
            | KEEP long, s
            """);
    }

    /** The whole combined score moves below the cut, and the filter stays above it. */
    public void testCombinedScoreBelowAFilter() {
        run("""
            FROM all_types
            | SORT long DESC
            | LIMIT 100
            | WHERE long > 10
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265]) * 0.7 + integer * 0.01
            | SORT s DESC, long
            | LIMIT 10
            | KEEP long, s
            """);
    }

    /** A function in a filter after the cut. */
    public void testFunctionInAFilter() {
        run("""
            FROM all_types
            | SORT long DESC
            | LIMIT 100
            | WHERE V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265]) > 0.5
            | KEEP long
            """);
    }

    /** An {@code EVAL} the score reads moves with it. */
    public void testScoreReadingAnotherEval() {
        run("""
            FROM all_types
            | SORT long DESC
            | LIMIT 100
            | EVAL k = integer * 2
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265]) + k
            | SORT s DESC, long
            | LIMIT 10
            | KEEP long, s
            """);
    }

    /** An alias that replaces a column of the cut stays above the cut. */
    public void testAliasReplacingAColumnOfTheCut() {
        run("""
            FROM all_types
            | SORT long DESC
            | LIMIT 100
            | EVAL long = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | SORT long DESC
            | LIMIT 10
            | KEEP long
            """);
    }

    /** A command that isn't an {@code EVAL} or a {@code WHERE} ends the run that moves. */
    public void testCommandBetweenTheCutAndTheFunction() {
        run("""
            FROM all_types
            | SORT long DESC
            | LIMIT 100
            | EVAL t = [1, 2]
            | MV_EXPAND t
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | KEEP long, s
            """);
    }

    /** A call in a {@code CASE} arm stays in the evaluator, so the data driver loads the vector. */
    public void testCallInALazyArm() {
        run("""
            FROM all_types
            | SORT long DESC
            | LIMIT 100
            | EVAL s = CASE(long >= 0, V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265]), 0.0)
            | SORT s DESC, long
            | LIMIT 10
            | KEEP long, s
            """);
    }

    /** A {@code LIMIT .. BY} is not a cut the rules move across. */
    public void testGroupedLimitIsNotMoved() {
        run("""
            FROM all_types
            | SORT long DESC
            | LIMIT 2 BY keyword
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | SORT s DESC, long
            | LIMIT 5
            | KEEP long, s
            """);
    }

    /** Without a cut below it the function stays where it is. */
    public void testNoCut() {
        run("""
            FROM all_types
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | SORT s DESC
            | LIMIT 10
            | KEEP long, s
            """);
    }

    /** A search before the cut is part of the query to the shards, so the rescoring after the cut moves. */
    public void testRescoreAfterAFullTextSearch() {
        run("""
            FROM all_types METADATA _score
            | WHERE MATCH(text, "hello")
            | SORT _score DESC, long
            | LIMIT 100
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | SORT s DESC, long
            | LIMIT 10
            | KEEP long, s
            """);
    }

    /** A search after the cut adds to {@code _score} once it has filtered, so nothing moves. */
    public void testSearchAfterTheCut() {
        run("""
            FROM all_types METADATA _score
            | SORT long DESC
            | LIMIT 100
            | WHERE MATCH(TO_TEXT(CONCAT(keyword, " hello")), "hello")
            | EVAL s = _score + V_DOT_PRODUCT(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | SORT s DESC, long
            | LIMIT 10
            | KEEP long, s
            """);
    }

    /** The fetch phase loads the other columns for the winners, and the score is still computed below the cut. */
    public void testRescoreWithTheFetchPhase() {
        builder("""
            FROM all_types
            | SORT long DESC
            | LIMIT 100
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | KEEP long, keyword, s
            """).stages(STAGES)
            .searchStats(new EsqlTestUtils.TestSearchStats())
            .pragmas(PRAGMAS)
            .flags(EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.ALWAYS))
            // the coordinator plans the fetch only once every node can run it
            .since(PlanFetch.PLANNER_MINIMUM)
            .nestedPath("fetch")
            .run();
    }

    /** The score after a FUSE is computed by the fetch, from the vector of each document that survived the cut. */
    public void testScoreAfterAFuseWithTheFetchPhase() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        builder("""
            FROM all_types METADATA _id, _index, _score
            | KEEP long, keyword, dense_vector, _id, _index, _score
            | FORK (WHERE long > 1 | SORT long DESC | LIMIT 20) (WHERE long < 100 | SORT long ASC | LIMIT 20)
            | FUSE
            | SORT _score DESC, long
            | LIMIT 10
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | KEEP long, keyword, s
            """).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION, Stage.PHYSICAL_OPTIMIZATION))
            .searchStats(new EsqlTestUtils.TestSearchStats())
            .pragmas(PRAGMAS)
            .flags(EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.ALWAYS))
            .singleConcreteIndex()
            .since(PlanFetch.COMPUTED_MINIMUM)
            .nestedPath("fetch")
            .run();
    }

    private static final String SCORE_AFTER_A_FUSE = """
        FROM all_types METADATA _id, _index, _score
        | KEEP long, dense_vector, _id, _index, _score
        | FORK (WHERE long > 1 | SORT long DESC | LIMIT 20) (WHERE long < 100 | SORT long ASC | LIMIT 20)
        | FUSE
        | SORT _score DESC, long
        | LIMIT 10
        | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
        | KEEP long, s
        """;

    private void runWithTheAutoFetchPhase(QueryPragmas pragmas) {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        builder(SCORE_AFTER_A_FUSE).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION))
            .searchStats(new EsqlTestUtils.TestSearchStats())
            .pragmas(pragmas)
            .flags(EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.AUTO))
            .singleConcreteIndex()
            .since(PlanFetch.COMPUTED_MINIMUM)
            .nestedPath("fetch")
            .run();
    }

    /** A fetch that computes the score saves the vector it reads, so the automatic mode plans it. */
    public void testAutoPlansTheFetchThatComputesTheScore() {
        runWithTheAutoFetchPhase(PRAGMAS);
    }

    /** Where the vector would still be fetched as a value, nothing else is large and the automatic mode keeps the plan eager. */
    public void testAutoKeepsTheScoreEagerWithoutTheFetchComputing() {
        runWithTheAutoFetchPhase(new QueryPragmas(Settings.EMPTY));
    }

    private void runSmallBranchesWithTheAutoFetchPhase(QueryPragmas pragmas) {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        builder(SCORE_AFTER_A_FUSE.replace("LIMIT 20", "LIMIT 5")).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION))
            .searchStats(new EsqlTestUtils.TestSearchStats())
            .pragmas(pragmas)
            .flags(EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.AUTO))
            .singleConcreteIndex()
            .since(PlanFetch.COMPUTED_MINIMUM)
            .nestedPath("fetch")
            .run();
    }

    /** Branches that keep fewer rows than twice the cut don't stop a fetch that computes the score: the vectors never cross. */
    public void testAutoPlansTheFetchThatComputesTheScoreOverSmallBranches() {
        runSmallBranchesWithTheAutoFetchPhase(PRAGMAS);
    }

    /** Without the fetch computing, the same branches save too little, and the plan stays eager. */
    public void testAutoKeepsSmallBranchesEagerWithoutTheFetchComputing() {
        runSmallBranchesWithTheAutoFetchPhase(new QueryPragmas(Settings.EMPTY));
    }

    /** A fetch that still loads the vector the score reads saves nothing, so the automatic mode keeps the small branches eager. */
    public void testAutoKeepsSmallBranchesEagerWhenTheVectorIsStillFetched() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        builder(SCORE_AFTER_A_FUSE.replace("LIMIT 20", "LIMIT 5").replace("| KEEP long, s\n", "")).stages(
            EnumSet.of(Stage.LOGICAL_OPTIMIZATION)
        )
            .searchStats(new EsqlTestUtils.TestSearchStats())
            .pragmas(PRAGMAS)
            .flags(EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.AUTO))
            .singleConcreteIndex()
            .since(PlanFetch.COMPUTED_MINIMUM)
            .nestedPath("fetch")
            .run();
    }

    /** FUSE turns a text column into a keyword, which the fetch converts above the columns it computes. */
    public void testScoreMovesWithATextColumnAfterAFuse() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        builder("""
            FROM all_types METADATA _id, _index, _score
            | KEEP long, text, dense_vector, _id, _index, _score
            | FORK (WHERE long > 1 | SORT long DESC | LIMIT 20) (WHERE long < 100 | SORT long ASC | LIMIT 20)
            | FUSE
            | SORT _score DESC, long
            | LIMIT 10
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | KEEP text, s
            """).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION))
            .searchStats(new EsqlTestUtils.TestSearchStats())
            .pragmas(PRAGMAS)
            .flags(EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.ALWAYS))
            .singleConcreteIndex()
            .since(PlanFetch.COMPUTED_MINIMUM)
            .nestedPath("fetch")
            .run();
    }

    /** Two aliases of one EVAL with the same name can't both be columns of the fetch. */
    public void testAliasesWithTheSameNameStayAbove() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        builder("""
            FROM all_types METADATA _id, _index, _score
            | KEEP long, text, dense_vector, _id, _index, _score
            | FORK (WHERE long > 1 | SORT long DESC | LIMIT 20) (WHERE long < 100 | SORT long ASC | LIMIT 20)
            | FUSE
            | SORT _score DESC, long
            | LIMIT 10
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265]), s = (s + 1) / 2
            | KEEP long, s
            """).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION))
            .searchStats(new EsqlTestUtils.TestSearchStats())
            .pragmas(PRAGMAS)
            .flags(EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.ALWAYS))
            .singleConcreteIndex()
            .since(PlanFetch.COMPUTED_MINIMUM)
            .nestedPath("fetch")
            .run();
    }

    /** A filter after the cut only drops rows, so the score below it is computed by the fetch too. */
    public void testScoreAfterAFilterWithTheFetchPhase() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        builder("""
            FROM all_types METADATA _id, _index, _score
            | KEEP long, dense_vector, _id, _index, _score
            | FORK (WHERE long > 1 | SORT long DESC | LIMIT 20) (WHERE long < 100 | SORT long ASC | LIMIT 20)
            | FUSE
            | SORT _score DESC, long
            | LIMIT 10
            | WHERE long > 5
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            | KEEP long, s
            """).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION))
            .searchStats(new EsqlTestUtils.TestSearchStats())
            .pragmas(PRAGMAS)
            .flags(EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.ALWAYS))
            .singleConcreteIndex()
            .since(PlanFetch.COMPUTED_MINIMUM)
            .nestedPath("fetch")
            .run();
    }

    /** A column that can fail stays above the filter, so it never runs on a row the filter dropped. */
    public void testOnlyTheScoreMovesBelowAFilter() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        builder("""
            FROM all_types METADATA _id, _index, _score
            | KEEP long, integer, dense_vector, _id, _index, _score
            | FORK (WHERE long > 1 | SORT long DESC | LIMIT 20) (WHERE long < 100 | SORT long ASC | LIMIT 20)
            | FUSE
            | SORT _score DESC, long
            | LIMIT 10
            | WHERE integer != 0
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265]), r = long / integer
            | KEEP long, s, r
            """).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION))
            .searchStats(new EsqlTestUtils.TestSearchStats())
            .pragmas(PRAGMAS)
            .flags(EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.ALWAYS))
            .singleConcreteIndex()
            .since(PlanFetch.COMPUTED_MINIMUM)
            .nestedPath("fetch")
            .run();
    }

    /** A column the nodes can't compute stays above the fetch, and doesn't keep the score from moving into it. */
    public void testScoreMovesWithAColumnTheNodesCannotCompute() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        builder("""
            FROM all_types METADATA _id, _index, _score
            | KEEP long, integer, dense_vector, _id, _index, _score
            | FORK (WHERE long > 1 | SORT long DESC | LIMIT 20) (WHERE long < 100 | SORT long ASC | LIMIT 20)
            | FUSE
            | SORT _score DESC, long
            | LIMIT 10
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265]), r = long / integer
            | KEEP long, s, r
            """).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION))
            .searchStats(new EsqlTestUtils.TestSearchStats())
            .pragmas(PRAGMAS)
            .flags(EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.ALWAYS))
            .singleConcreteIndex()
            .since(PlanFetch.COMPUTED_MINIMUM)
            .nestedPath("fetch")
            .run();
    }

    /** A query that ends with the score returns the columns the fetch loads. */
    public void testScoreAsTheLastCommandWithTheFetchPhase() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        builder("""
            FROM all_types METADATA _id, _index, _score
            | KEEP long, integer, dense_vector, _id, _index, _score
            | FORK (WHERE long > 1 | SORT long DESC | LIMIT 20) (WHERE long < 100 | SORT long ASC | LIMIT 20)
            | FUSE
            | SORT _score DESC, long
            | LIMIT 10
            | EVAL s = V_COSINE(dense_vector, [0.78354394, 0.089722395, 0.88437265])
            """).stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION))
            .searchStats(new EsqlTestUtils.TestSearchStats())
            .pragmas(PRAGMAS)
            .flags(EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.ALWAYS))
            .singleConcreteIndex()
            .since(PlanFetch.COMPUTED_MINIMUM)
            .nestedPath("fetch")
            .run();
    }
}
