/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.optimizer.GoldenTestCase;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags.FetchPhaseMode;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.EnumSet;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;

/**
 * The plans of the fetch phase, next to the plans the same queries get without it. Each test writes two sets of files:
 * {@code fetch/} with the fetch phase on every plan that can use it, whether it pays off or not, and {@code eager/}
 * without. The {@code logical_optimization} file shows where the rule put the fetch. The {@code physical_optimization}
 * file is the plan the coordinator ships, {@code local_reduce_planned_*} are the node reduce stage and the data driver
 * plan a data node splits it into, and {@code local_reduce_physical_optimization_data_driver} is the data driver plan
 * after local optimization.
 */
public class FetchPhaseGoldenTests extends GoldenTestCase {

    @ParametersFactory(argumentFormatting = "%1$s")
    public static Iterable<Object[]> parameters() {
        return goldenModes();
    }

    public FetchPhaseGoldenTests(@Name("mode") String mode) {
        super(mode);
    }

    private static final EnumSet<Stage> STAGES = EnumSet.of(
        Stage.LOGICAL_OPTIMIZATION,
        Stage.PHYSICAL_OPTIMIZATION,
        Stage.NODE_REDUCE,
        Stage.NODE_REDUCE_LOCAL_PHYSICAL_OPTIMIZATION
    );

    /**
     * The stages of a {@code FORK}. The node reduce stages plan the data nodes of a plan with one exchange, and a
     * {@code FORK} has one per branch.
     */
    private static final EnumSet<Stage> FORK_STAGES = EnumSet.of(
        Stage.LOGICAL_OPTIMIZATION,
        Stage.PHYSICAL_OPTIMIZATION,
        Stage.LOCAL_PHYSICAL_OPTIMIZATION
    );

    /**
     * Each branch sends the documents of its rows with the columns its cut reads, and the fetch loads the other columns
     * for the ten rows of the cut after the merge. The fetch reads the readers of the query's snapshot, so the query
     * reads a concrete index and every node can fetch from a snapshot.
     */
    public void testFork() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        String query = """
            FROM employees
            | FORK ( WHERE salary > 50000 | SORT hire_date DESC | LIMIT 20 )
                   ( WHERE languages > 2 | SORT hire_date DESC | LIMIT 20 )
            | SORT hire_date DESC
            | LIMIT 10
            | KEEP first_name, last_name, hire_date, _fork
            """;
        withFetchPhase(query, EsqlTestUtils.TEST_SEARCH_STATS).stages(FORK_STAGES)
            .singleConcreteIndex()
            .since(PlanFetch.SNAPSHOT_MINIMUM)
            .run();
        withoutFetchPhase(query, EsqlTestUtils.TEST_SEARCH_STATS).stages(FORK_STAGES).singleConcreteIndex().run();
    }

    /**
     * {@code FUSE} keeps the first {@code _doc} of each document instead of the {@code FIRST} of each column, and the
     * fetch loads those columns for the ten documents of the cut after it, from the readers of the query's snapshot.
     */
    public void testFuse() {
        assumeTrue("the fetch of a FUSE reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        String query = """
            FROM employees METADATA _id, _index, _score
            | FORK ( WHERE salary > 50000 | SORT hire_date DESC | LIMIT 20 )
                   ( WHERE languages > 2 | SORT hire_date DESC | LIMIT 20 )
            | FUSE
            | SORT _score DESC
            | LIMIT 10
            | KEEP first_name, last_name, _score
            """;
        withFetchPhase(query, EsqlTestUtils.TEST_SEARCH_STATS).stages(FORK_STAGES)
            .singleConcreteIndex()
            .since(PlanFetch.SNAPSHOT_MINIMUM)
            .run();
        // the eager plan covers the versions the fetch plan covers. Below them, SUM plans another overflow mode.
        withoutFetchPhase(query, EsqlTestUtils.TEST_SEARCH_STATS).stages(FORK_STAGES)
            .singleConcreteIndex()
            .since(PlanFetch.PLANNER_MINIMUM)
            .run();
    }

    /** The sort key crosses the exchange, the kept columns are fetched for the ten winners, the filter field stays local. */
    public void testTopN() {
        runBoth("""
            FROM employees
            | WHERE salary > 50000
            | SORT hire_date DESC
            | LIMIT 10
            | KEEP first_name, last_name, hire_date
            """, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    /** The same query when the sort cannot be pushed to Lucene: every data driver sorts, the node cut merges. */
    public void testTopNNotPushedToLucene() {
        runBoth("""
            FROM employees
            | WHERE salary > 50000
            | SORT hire_date DESC
            | LIMIT 10
            | KEEP first_name, last_name, hire_date
            """, unindexedStats());
    }

    /** The sort key crosses the exchange even though the query does not return it. */
    public void testSortKeyNotKept() {
        runBoth("""
            FROM employees
            | SORT hire_date
            | LIMIT 10
            | KEEP first_name, last_name
            """, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    /** Without KEEP every column is fetched, and a projection on top restores the original column order. */
    public void testNoKeep() {
        runBoth("""
            FROM employees
            | SORT emp_no
            | LIMIT 5
            """, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    /** A value computed before the cut crosses the exchange as a value. Its inputs never leave the data node. */
    public void testEvalBeforeTheCut() {
        runBoth("""
            FROM employees
            | EVAL full_name = CONCAT(first_name, " ", last_name)
            | SORT hire_date
            | LIMIT 10
            | KEEP full_name, salary
            """, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    /** MV_EXPAND before the cut runs on the data node. The expanded column crosses the exchange as a value. */
    public void testMvExpandBeforeTheCut() {
        runBoth("""
            FROM employees
            | MV_EXPAND job_positions
            | SORT hire_date
            | LIMIT 10
            | KEEP first_name, job_positions
            """, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    /** DISSECT before the cut reads its input on the data node, so the input crosses the exchange as a value too. */
    public void testDissectBeforeTheCut() {
        runBoth("""
            FROM employees
            | DISSECT first_name "%{name}"
            | SORT name
            | LIMIT 10
            | KEEP first_name, name, last_name
            """, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    /** WHERE and EVAL after the cut run on the coordinator over the fetched columns. */
    public void testWhereAndEvalAfterTheCut() {
        runBoth("""
            FROM employees
            | SORT hire_date
            | LIMIT 10
            | WHERE salary > 50000
            | EVAL monthly = salary / 12
            | KEEP first_name, monthly
            """, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    /** {@code HIGHLIGHT} after the cut reads the fetched text on the coordinator, so the fetch sits right below it. */
    public void testHighlightAfterTheCut() {
        String query = """
            FROM books
            | WHERE MATCH(description, "ring")
            | SORT book_no
            | LIMIT 5
            | HIGHLIGHT ON description
            | KEEP book_no, title, highlight_description
            """;
        withFetchPhase(query, EsqlTestUtils.TEST_SEARCH_STATS).run();
        // older nodes can't plan a HIGHLIGHT that takes its query from the WHERE
        withoutFetchPhase(query, EsqlTestUtils.TEST_SEARCH_STATS).since(Highlight.ESQL_HIGHLIGHT_IMPLICIT_QUERY_AND_FIELDS).run();
    }

    /** {@code _source} is the column the fetch phase saves the most on. */
    public void testSource() {
        runBoth("""
            FROM employees METADATA _source
            | SORT emp_no
            | LIMIT 3
            | KEEP emp_no, _source
            """, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    /** {@code _score} is computed by the query, not stored with the document, so it crosses the exchange. */
    public void testScore() {
        runBoth("""
            FROM employees METADATA _score
            | WHERE first_name == "Georgi"
            | SORT _score DESC
            | LIMIT 10
            | KEEP first_name, last_name, _score
            """, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    /** The chunks {@code TOP_SNIPPETS} returns after the cut are fetched, so only the winners score their chunks. */
    public void testTopSnippetsChunksAfterTheCut() {
        runTopSnippetsChunks("""
            FROM semantic_chunks
            | SORT title
            | LIMIT 10
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"num_snippets": 2})
            | KEEP title, chunks
            """);
    }

    /** An expression before the cut reads the chunks of every candidate row, so they are scored on the data node. */
    public void testTopSnippetsChunksInAnExpressionBeforeTheCut() {
        runTopSnippetsChunks("""
            FROM semantic_chunks
            | EVAL n = MV_COUNT(TOP_SNIPPETS(body, "dragons"))
            | SORT title
            | LIMIT 10
            | KEEP title, n
            """);
    }

    /** A filter before the cut scores the chunks of every candidate row, so the winners don't score them a second time. */
    public void testTopSnippetsChunksInAFilterBeforeTheCut() {
        runTopSnippetsChunks("""
            FROM semantic_chunks
            | EVAL chunks = TOP_SNIPPETS(body, "dragons")
            | WHERE MV_COUNT(chunks) > 0
            | SORT title
            | LIMIT 10
            | KEEP title, chunks
            """);
    }

    /**
     * The tags of {@code highlight} travel in the column's config and the loader wraps each chunk, so the call is the bare column,
     * which is deferred as in {@link #testTopSnippetsChunksAfterTheCut}: only the winners score and wrap their chunks.
     */
    public void testTopSnippetsChunksWithHighlightAfterTheCut() {
        runTopSnippetsChunks("""
            FROM semantic_chunks
            | SORT title
            | LIMIT 10
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"num_snippets": 2, "highlight": true})
            | KEEP title, chunks
            """);
    }

    /**
     * An EVAL of the highlighted call before the cut only renames the column, which carries the tags, so unlike
     * {@link #testTopSnippetsChunksInAnExpressionBeforeTheCut} the column is still deferred and only the winners score their chunks.
     */
    public void testTopSnippetsChunksWithHighlightBeforeTheCut() {
        runTopSnippetsChunks("""
            FROM semantic_chunks
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"num_snippets": 2, "highlight": true})
            | SORT title
            | LIMIT 10
            | KEEP title, chunks
            """);
    }

    /**
     * The chunks after {@code FUSE}. With the fetch phase no branch extracts its chunk column and the aggregation keeps no
     * {@code FIRST} of it: the fetch scores the chunks of the ten winners. Without it each branch extracts its chunk column after
     * its own cut and the aggregation keeps {@code FIRST(...) WHERE ... IS NOT NULL} of it.
     */
    public void testTopSnippetsChunksAfterFuse() {
        runTopSnippetsChunksAfterFork("""
            FROM semantic_chunks METADATA _id, _index, _score
            | FORK ( WHERE title IS NOT NULL | SORT title | LIMIT 20 )
                   ( WHERE title IS NULL | SORT title | LIMIT 20 )
            | FUSE
            | SORT _score DESC
            | LIMIT 10
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"num_snippets": 2})
            | KEEP title, chunks
            """);
    }

    /** Right after a {@code FORK} the fetch loads the chunks under the id of the merged column, for the ten rows of the cut. */
    public void testTopSnippetsChunksAfterFork() {
        runTopSnippetsChunksAfterFork("""
            FROM semantic_chunks
            | FORK ( WHERE title IS NOT NULL | SORT title | LIMIT 20 )
                   ( WHERE title IS NULL | SORT title | LIMIT 20 )
            | SORT title
            | LIMIT 10
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"num_snippets": 2})
            | KEEP _fork, title, chunks
            """);
    }

    /**
     * The call between {@code FUSE} and the cut only renames the copy {@code FUSE} keeps, which nothing reads before the cut. These
     * files record whether the fetch still loads it.
     */
    public void testTopSnippetsChunksAfterFuseBeforeTheCut() {
        runTopSnippetsChunksAfterFork("""
            FROM semantic_chunks METADATA _id, _index, _score
            | FORK ( WHERE title IS NOT NULL | SORT title | LIMIT 20 )
                   ( WHERE title IS NULL | SORT title | LIMIT 20 )
            | FUSE
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"num_snippets": 2})
            | SORT _score DESC
            | LIMIT 10
            | KEEP title, chunks
            """);
    }

    /** Without a {@code SORT} after {@code FUSE} its {@code LIMIT} is no cut, so both plans score the chunks in every branch. */
    public void testTopSnippetsChunksAfterFuseWithoutSort() {
        runTopSnippetsChunksAfterFork("""
            FROM semantic_chunks METADATA _id, _index, _score
            | FORK ( WHERE title IS NOT NULL | SORT title | LIMIT 20 )
                   ( WHERE title IS NULL | SORT title | LIMIT 20 )
            | FUSE
            | LIMIT 10
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"num_snippets": 2})
            | KEEP title, chunks
            """);
    }

    /**
     * The chunks of a {@code FORK} with and without the fetch phase. The fetch reads the readers of the query's snapshot, so the
     * query reads a concrete index and every node can fetch from a snapshot and return the chunks.
     */
    private void runTopSnippetsChunksAfterFork(String query) {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        assumeTrue(
            "requires capability fn_top_snippets_semantic_chunks_after_fork",
            EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false)
                .capabilities()
                .contains("fn_top_snippets_semantic_chunks_after_fork")
        );
        withFetchPhase(query, unindexedStats()).stages(FORK_STAGES)
            .singleConcreteIndex()
            .since(TransportVersion.max(PlanFetch.SNAPSHOT_MINIMUM, SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN))
            .run();
        withoutFetchPhase(query, unindexedStats()).stages(FORK_STAGES)
            .singleConcreteIndex()
            .since(TransportVersion.max(PlanFetch.PLANNER_MINIMUM, SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN))
            .run();
    }

    private void runTopSnippetsChunks(String query) {
        assumeTrue(
            "requires capability fn_top_snippets_semantic_chunks",
            EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false).capabilities().contains("fn_top_snippets_semantic_chunks")
        );
        withFetchPhase(query, unindexedStats()).since(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN).run();
        withoutFetchPhase(query, unindexedStats()).since(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN).run();
    }

    private void runBoth(String query, SearchStats searchStats) {
        withFetchPhase(query, searchStats).run();
        withoutFetchPhase(query, searchStats).run();
    }

    private TestBuilder withFetchPhase(String query, SearchStats searchStats) {
        return builder(query).stages(STAGES)
            .searchStats(searchStats)
            .flags(EsqlFlags.withFetchPhase(FetchPhaseMode.ALWAYS))
            // the coordinator plans the fetch only once every node can run it
            .since(PlanFetch.PLANNER_MINIMUM)
            .nestedPath("fetch");
    }

    private TestBuilder withoutFetchPhase(String query, SearchStats searchStats) {
        return builder(query).stages(STAGES)
            .searchStats(searchStats)
            .flags(EsqlFlags.withFetchPhase(FetchPhaseMode.DISABLED))
            .nestedPath("eager");
    }

    // Prevents TopN pushdown.
    private static EsqlTestUtils.TestSearchStats unindexedStats() {
        return new EsqlTestUtils.TestSearchStats() {
            @Override
            public boolean isIndexed(FieldAttribute.FieldName field) {
                return false;
            }
        };
    }
}
