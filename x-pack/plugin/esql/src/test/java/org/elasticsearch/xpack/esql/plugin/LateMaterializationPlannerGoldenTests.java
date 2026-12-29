/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.optimizer.GoldenTestCase;

import java.util.EnumSet;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;

public class LateMaterializationPlannerGoldenTests extends GoldenTestCase {

    @ParametersFactory(argumentFormatting = "%1$s")
    public static Iterable<Object[]> parameters() {
        return goldenModes();
    }

    public LateMaterializationPlannerGoldenTests(@Name("mode") String mode) {
        super(mode);
    }

    private static final EnumSet<Stage> STAGES = EnumSet.of(
        Stage.PHYSICAL_OPTIMIZATION,
        Stage.NODE_REDUCE,
        Stage.NODE_REDUCE_LOCAL_PHYSICAL_OPTIMIZATION
    );

    public void testBasicTopNLateMaterialization() {
        String query = """
            FROM employees
            | keep hire_date, salary, emp_no
            | SORT hire_date
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testMultipleTopN() {
        String query = """
            FROM employees
            | keep hire_date, salary, emp_no
            | SORT hire_date
            | LIMIT 20
            | SORT salary
            | LIMIT 10
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testSomeFieldsNeededBeforeLateMaterialization() {
        String query = """
            FROM employees
            | keep hire_date, salary, emp_no
            | WHERE salary > 10000
            | SORT hire_date
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testMultipleFieldSortTopN() {
        String query = """
            FROM employees
            | keep hire_date, emp_no, height
            | SORT hire_date, height
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testExpressionSortTopNKeepBeforeSort() {
        String query = """
            FROM employees
            | keep hire_date, height
            | SORT sin(height) * 2
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testExpressionSortTopNKeepAfterSort() {
        String query = """
            FROM employees
            | SORT sin(height) * 2
            | keep hire_date
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testPushedDownTopN() {
        String query = """
            FROM employees
            | keep emp_no, height
            | SORT height
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES); // default stats are indexed.
    }

    public void testPushedDownTopNWithFilter() {
        String query = """
            FROM employees
            | WHERE salary > 10000
            | keep emp_no, height
            | SORT height
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES); // default stats are indexed.
    }

    public void testTopNWithMissingSortField() {
        String query = """
            FROM employees
            | keep hire_date, salary, emp_no
            | SORT hire_date
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES, missingFieldStats("hire_date"));
    }

    public void testLookupJoinOnDataNode() {
        String query = """
            FROM employees
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | WHERE emp_no >= 10091 AND emp_no < 10094
            | SORT emp_no
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testTopNThenStats() {
        String query = """
            FROM employees
            | keep hire_date, salary, emp_no
            | SORT hire_date
            | LIMIT 20
            | STATS max_salary = MAX(salary), count = COUNT(*)
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testNullifiedFieldWithLateMaterialization() {
        String query = """
            SET unmapped_fields="nullify";
            FROM employees
            | KEEP hire_date, salary, emp_no, does_not_exist
            | SORT hire_date
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testNullifiedFieldAsSort() {
        String query = """
            SET unmapped_fields="nullify";
            FROM employees
            | KEEP hire_date, salary, does_not_exist
            | SORT does_not_exist
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testMvExpandBeforeTopN() {
        String query = """
            FROM employees
            | keep emp_no, job_positions, salary
            | MV_EXPAND job_positions
            | SORT salary
            | LIMIT 20
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testBasicTopNByLateMaterialization() {
        String query = """
            FROM employees
            | keep hire_date, salary, languages, emp_no
            | SORT hire_date
            | LIMIT 5 BY languages
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testMultipleTopNBy() {
        String query = """
            FROM employees
            | keep hire_date, salary, languages, gender, emp_no
            | SORT hire_date
            | LIMIT 5 BY languages
            | SORT salary
            | LIMIT 3 BY gender
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testTopNByWithFilter() {
        String query = """
            FROM employees
            | keep hire_date, salary, languages, emp_no
            | WHERE salary > 10000
            | SORT hire_date
            | LIMIT 5 BY languages
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testTopNByWithMissingSortField() {
        String query = """
            FROM employees
            | keep hire_date, salary, languages, emp_no
            | SORT hire_date
            | LIMIT 5 BY languages
            """;
        runGoldenTest(query, STAGES, missingFieldStats("hire_date"));
    }

    public void testBasicLimitByLateMaterialization() {
        String query = """
            FROM employees
            | keep salary, languages, emp_no
            | LIMIT 5 BY languages
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testLimitByMultipleGroupings() {
        String query = """
            FROM employees
            | keep salary, languages, gender, emp_no
            | LIMIT 3 BY languages, gender
            """;
        runGoldenTest(query, STAGES, unindexedStats());
    }

    public void testLimitByWithMissingGroupField() {
        String query = """
            FROM employees
            | keep salary, languages, emp_no
            | LIMIT 5 BY languages
            """;
        runGoldenTest(query, STAGES, missingFieldStats("languages"));
    }

    /** A call after the cut loads the chunk column after the node-level TopN, for at most 10 rows per node. */
    public void testTopSnippetsChunksAfterTopN() {
        topSnippetsChunksGoldenTest("""
            FROM semantic_chunks
            | SORT title
            | LIMIT 10
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"num_snippets": 2})
            | KEEP title, chunks
            """);
    }

    /** An EVAL whose whole expression is the call becomes a projection, so the column is still loaded after the TopN. */
    public void testTopSnippetsChunksEvalBeforeTopN() {
        topSnippetsChunksGoldenTest("""
            FROM semantic_chunks
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"num_snippets": 2})
            | SORT title
            | LIMIT 10
            | KEEP title, chunks
            """);
    }

    /**
     * Inside a FORK branch the column belongs to that branch's relation, and the branch's fragment reads it above its TopN.
     * Only the physical plan: the node-reduce stages handle a single exchange, and FORK has one per branch.
     */
    public void testTopSnippetsChunksInsideForkBranch() {
        topSnippetsChunksGoldenTest("""
            FROM semantic_chunks
            | FORK (SORT title | LIMIT 10 | EVAL chunks = TOP_SNIPPETS(body, "dragons"))
                   (SORT title | LIMIT 5 | EVAL chunks = "none")
            | KEEP _fork, title, chunks
            """, EnumSet.of(Stage.PHYSICAL_OPTIMIZATION));
    }

    /**
     * After FUSE each branch has a chunk column of its own, and each branch's fragment extracts it after the branch's TopN, as a
     * plan of one relation does. The aggregation of FUSE keeps any value of it per document. Only the physical plan, as in
     * {@link #testTopSnippetsChunksInsideForkBranch}.
     */
    public void testTopSnippetsChunksAfterFuse() {
        assumeTrue(
            "requires capability fn_top_snippets_semantic_chunks_after_fork",
            EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false)
                .capabilities()
                .contains("fn_top_snippets_semantic_chunks_after_fork")
        );
        topSnippetsChunksGoldenTest("""
            FROM semantic_chunks METADATA _id, _index, _score
            | FORK (WHERE title IS NOT NULL | SORT title | LIMIT 10)
                   (WHERE title IS NULL | SORT title | LIMIT 5)
            | FUSE
            | LIMIT 10
            | EVAL chunks = TOP_SNIPPETS(body, "dragons")
            | KEEP title, chunks
            """, EnumSet.of(Stage.PHYSICAL_OPTIMIZATION));
    }

    /** A larger expression before the SORT is computed for every row, so the column is loaded before the TopN. */
    public void testTopSnippetsChunksInExpressionBeforeTopN() {
        topSnippetsChunksGoldenTest("""
            FROM semantic_chunks
            | EVAL n = MV_COUNT(TOP_SNIPPETS(body, "dragons"))
            | SORT title
            | LIMIT 10
            | KEEP title, n
            """);
    }

    /**
     * The tags of {@code highlight} travel in the column's config and the loader wraps each chunk, so the call is still the bare
     * column and, as in {@link #testTopSnippetsChunksEvalBeforeTopN}, the column is loaded after the TopN.
     */
    public void testTopSnippetsChunksWithHighlightEvalBeforeTopN() {
        topSnippetsChunksGoldenTest("""
            FROM semantic_chunks
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"num_snippets": 2, "highlight": true})
            | SORT title
            | LIMIT 10
            | KEEP title, chunks
            """);
    }

    private void topSnippetsChunksGoldenTest(String query) {
        topSnippetsChunksGoldenTest(query, STAGES);
    }

    private void topSnippetsChunksGoldenTest(String query, EnumSet<Stage> stages) {
        assumeTrue(
            "requires capability fn_top_snippets_semantic_chunks",
            EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false).capabilities().contains("fn_top_snippets_semantic_chunks")
        );
        builder(query).stages(stages).searchStats(unindexedStats()).since(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN).run();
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

    // Returns false for exists() for the specified field, simulating a missing field on the data node.
    private static EsqlTestUtils.TestSearchStats missingFieldStats(String missingField) {
        return new EsqlTestUtils.TestSearchStats() {
            @Override
            public boolean exists(FieldAttribute.FieldName field) {
                return Objects.equals(field.string(), missingField) == false;
            }

            @Override
            public boolean isIndexed(FieldAttribute.FieldName field) {
                return exists(field);
            }
        };
    }
}
