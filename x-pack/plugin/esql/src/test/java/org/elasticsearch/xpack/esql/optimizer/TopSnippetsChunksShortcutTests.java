/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.analysis.AnalyzerTestCase;
import org.elasticsearch.xpack.esql.analysis.TopSnippetsChunksLineageTests;
import org.elasticsearch.xpack.esql.analysis.TopSnippetsChunksLineageTests.Case;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsStatsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.stats.SearchStats;
import org.junit.Before;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * A filter, a sort or a {@code COUNT} on the chunks of a {@code TOP_SNIPPETS} call stays in the compute engine after every command
 * that keeps lineage. The chunk column is named after {@code body}, which is indexed, so a rule that looks the column up by
 * name could push an {@code exists} query, a sort or a count of {@code body} to Lucene and drop rows or give wrong totals.
 * The queries are the ones of {@link TopSnippetsChunksLineageTests#CASES} that return chunks, called with {@code "type": "semantic"}
 * so that a call that fell back to lexical snippets would fail analysis instead of passing for lack of a chunk column. The commands
 * of those queries only touch {@code title}, so a pushed query or sort that mentions {@code body} comes from the operator over the
 * chunk column.
 */
public class TopSnippetsChunksShortcutTests extends AnalyzerTestCase {

    /** Every field is indexed and single-valued, so anything that can be pushed to Lucene is. */
    private static final SearchStats STATS = new EsqlTestUtils.TestSearchStats() {
        @Override
        public boolean isSingleValue(FieldAttribute.FieldName field) {
            return true;
        }
    };

    private static final String FILTER = " | WHERE c IS NOT NULL";
    private static final String SORT = " | SORT c";
    private static final String COUNT = " | STATS n = COUNT(c)";

    public TopSnippetsChunksShortcutTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireSemanticChunksCapability() {
        assumeTrue("requires capability fn_top_snippets_semantic_chunks", TopSnippetsChunksLineageTests.chunksAreAvailable());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testNothingOverTheChunkColumnIsPushedToLucene() {
        for (Case testCase : TopSnippetsChunksLineageTests.CASES) {
            if (testCase.returnsChunks() == false || testCase.enabled() == false || runsASubPlan(testCase)) {
                continue;
            }
            for (String above : List.of(FILTER, SORT, COUNT)) {
                String query = testCase.query(TopSnippetsChunksLineageTests.SEMANTIC) + above;
                PhysicalPlan plan = plan(query);
                assertTrue(query, plan.anyMatch(EsQueryExec.class::isInstance));
                assertFalse(query, plan.anyMatch(EsStatsQueryExec.class::isInstance));
                plan.forEachDown(EsQueryExec.class, exec -> {
                    assertThat(query, String.valueOf(exec.query()), not(containsString("body")));
                    assertThat(query, String.valueOf(exec.sorts()), not(containsString("body")));
                });
            }
        }
    }

    /** The same operators over an ordinary column are pushed, so the assertions above can fail. */
    public void testTheSameOperatorsOverAPlainColumnArePushed() {
        String base = "FROM semantic_chunks | EVAL c = title";

        PhysicalPlan filtered = plan(base + FILTER);
        assertThat(String.valueOf(filtered.collectLeaves().getFirst()), containsString("title"));

        PhysicalPlan sorted = plan(base + SORT);
        assertThat(String.valueOf(as(sorted.collectLeaves().getFirst(), EsQueryExec.class).sorts()), containsString("title"));

        assertTrue(plan(base + COUNT).anyMatch(EsStatsQueryExec.class::isInstance));
    }

    /**
     * The unit planner cannot map {@code IN} subqueries and {@code INLINE STATS}: the engine runs the subquery or the aggregate as a
     * separate plan first and plans the main query against its result.
     */
    private static boolean runsASubPlan(Case testCase) {
        return testCase.plan() != null
            && (AbstractInSubqueryJoin.class.isAssignableFrom(testCase.plan()) || InlineStats.class.isAssignableFrom(testCase.plan()));
    }

    private PhysicalPlan plan(String query) {
        TestAnalyzer analyzer = TopSnippetsChunksLineageTests.semanticChunks(
            analyzer().minimumTransportVersion(minimumVersionAtLeast(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN))
        );
        LogicalPlan logical = analyzer.statement(query);
        return new TestPlannerOptimizer(TEST_CFG, analyzer.lastAnalyzer()).plan(logical, STATS);
    }
}
