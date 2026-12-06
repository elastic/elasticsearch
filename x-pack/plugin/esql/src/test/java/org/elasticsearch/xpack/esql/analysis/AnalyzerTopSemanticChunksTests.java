/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.Build;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSemanticChunks;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.FieldSemantics;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsConstant;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.loadMappingWithSemanticText;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;

/**
 * Analysis of {@code TOP_SEMANTIC_CHUNKS}: a call on a {@code semantic_text} field that still holds one document's values becomes a
 * hidden chunk column of the index relation, and every other call fails verification with the reason. The index is the
 * {@code semantic_chunks} test mapping, where {@code body} and {@code body_dense} are {@code semantic_text}, {@code summary} is
 * {@code text} and {@code title} is {@code keyword}.
 */
public class AnalyzerTopSemanticChunksTests extends AnalyzerTestCase {

    public AnalyzerTopSemanticChunksTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireSnapshot() {
        assumeTrue("TOP_SEMANTIC_CHUNKS is snapshot-only", Build.current().isSnapshot());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testCallBecomesAChunkColumnOfTheRelation() {
        LogicalPlan plan = semanticChunks().statement("""
            FROM semantic_chunks
            | EVAL c = TOP_SEMANTIC_CHUNKS(body, "dragons", {"num_chunks": 3, "order": "none", "num_words": 20})
            """);
        FieldAttribute column = onlyChunkColumn(plan);
        assertThat(column.name(), equalTo("$$body$chunks$1"));
        assertTrue(column.synthetic());
        assertThat(column.fieldName().string(), equalTo("body"));
        assertThat(column.source().text(), startsWith("TOP_SEMANTIC_CHUNKS(body, \"dragons\""));
        SemanticChunksEsField field = (SemanticChunksEsField) column.field();
        assertThat(field.numChunks(), equalTo(3));
        assertFalse(field.scoreOrder());
        assertThat(field.numWords(), equalTo(20));
        assertThat(field.queryText(), equalTo("dragons"));
        assertThat(field.queryBuilder(), nullValue());

        Alias c = only(plan, Eval.class).fields().getFirst();
        assertThat(((FieldAttribute) c.child()).id(), equalTo(column.id()));
        assertThat(Expressions.names(plan.output()), hasItem("c"));
        assertThat(Expressions.names(plan.output()), everyItem(not(startsWith("$$"))));
    }

    public void testDefaultOptions() {
        SemanticChunksEsField field = (SemanticChunksEsField) onlyChunkColumn(
            semanticChunks().statement("FROM semantic_chunks | EVAL c = TOP_SEMANTIC_CHUNKS(body_dense, \"dragons\")")
        ).field();
        assertThat(field.numChunks(), equalTo(TopSemanticChunks.DEFAULT_NUM_CHUNKS));
        assertTrue(field.scoreOrder());
        assertThat(field.numWords(), equalTo(0));
    }

    public void testQueryParameterFoldsToConstant() {
        LogicalPlan plan = semanticChunks().query(
            "FROM semantic_chunks | EVAL c = TOP_SEMANTIC_CHUNKS(body, ?q)",
            new QueryParams(List.of(paramAsConstant("q", "dragons")))
        );
        assertThat(((SemanticChunksEsField) onlyChunkColumn(plan).field()).queryText(), equalTo("dragons"));
    }

    public void testEveryCallGetsItsOwnColumn() {
        LogicalPlan plan = semanticChunks().statement("""
            FROM semantic_chunks
            | EVAL a = TOP_SEMANTIC_CHUNKS(body, "dragons"), b = TOP_SEMANTIC_CHUNKS(body, "dragons")
            | WHERE TOP_SEMANTIC_CHUNKS(body_dense, "bread") IS NOT NULL
            """);
        assertThat(Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1", "$$body$chunks$2", "$$body_dense$chunks$3"));
        assertThat(chunkColumns(plan).stream().map(FieldAttribute::id).distinct().toList(), hasSize(3));
    }

    /** Commands between the index and the call that keep each row tied to one document: the call gets chunks. */
    public void testChunksAfterDocPreservingCommands() {
        assertChunks("body", "WHERE title IS NOT NULL", "SORT title", "LIMIT 3", "LIMIT 1 BY title", "SAMPLE 0.5", "DEDUP");
        assertChunks("body", "KEEP title, body", "DROP summary");
        assertChunks("b", "RENAME body AS b", "EVAL b = body", "RENAME body AS a | EVAL b = a");
        assertChunks("body", "MV_EXPAND title");
        assertChunks("body", "DISSECT title \"%{a} %{b}\"", "GROK title \"%{WORD:a}\"", "ENRICH languages ON title");
        assertChunks("body", "INLINE STATS n = COUNT(*) BY title", "EVAL n = 1, t = NOW() | CHANGE_POINT n ON t");
        assertChunks("body", "HIGHLIGHT \"dragons\" ON summary");
        assertChunks(
            "body",
            "RERANK \"dragons\" ON title WITH { \"inference_id\" : \"reranking-inference-id\" }",
            "COMPLETION answer = CONCAT(\"Summarize: \", title) WITH { \"inference_id\" : \"completion-inference-id\" }"
        );
        assertChunks("body", "WHERE title IN (FROM semantic_chunks | KEEP title)");
    }

    public void testChunksAfterTextExtractionCommands() {
        assumeTrue("URI_PARTS", EsqlCapabilities.Cap.URI_PARTS_COMMAND.isEnabled());
        assumeTrue("USER_AGENT", EsqlCapabilities.Cap.USER_AGENT_COMMAND.isEnabled());
        assumeTrue("REGISTERED_DOMAIN", EsqlCapabilities.Cap.REGISTERED_DOMAIN_COMMAND.isEnabled());
        assumeTrue("IP_LOCATION", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        assertChunks("body", "URI_PARTS p = title", "USER_AGENT p = title", "REGISTERED_DOMAIN p = title", "IP_LOCATION g = title");
    }

    public void testChunksAfterVectorCommands() {
        assumeTrue("DENSE_VECTOR", EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND.isEnabled());
        String denseVector = "DENSE_VECTOR v = title WITH { \"inference_id\": \"text-embedding-inference-id\" }";
        assertChunks("body", denseVector, denseVector + " | LIMIT 10 | MMR ON v LIMIT 3");
    }

    public void testChunksInsideAForkBranch() {
        LogicalPlan plan = semanticChunks().statement("""
            FROM semantic_chunks
            | FORK (EVAL c = TOP_SEMANTIC_CHUNKS(body, "dragons")) (EVAL c = "none")
            | KEEP c
            """);
        assertThat(Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
        assertThat(Expressions.names(plan.output()), contains("c"));
    }

    public void testComputedArgument() {
        String message = "[TOP_SEMANTIC_CHUNKS] cannot operate on [{}], which is computed in the query and has no stored chunks. "
            + "Use TOP_SNIPPETS to get snippets of computed columns.";
        // Functions of a text column return keyword, so only columns that commands create can still be text.
        error("INLINE STATS n = COUNT(*) BY x = body | EVAL c = TOP_SEMANTIC_CHUNKS(x, \"q\")", message, "x");
        error("ENRICH books ON title | EVAL c = TOP_SEMANTIC_CHUNKS(description, \"q\")", message, "description");
    }

    public void testAfterMvExpandOfTheField() {
        error(
            "MV_EXPAND body | EVAL c = TOP_SEMANTIC_CHUNKS(body, \"q\")",
            "[TOP_SEMANTIC_CHUNKS] cannot be used after MV_EXPAND of [{}], because the stored chunks cover every value of the "
                + "document. Call it before MV_EXPAND.",
            "body"
        );
    }

    /** Commands that merge or multiply rows, named as the user wrote them even where the plan node is an Aggregate. */
    public void testAfterCommandsThatMergeRows() {
        assertBrokenBy("STATS", "STATS n = COUNT(*) BY body");
        assertBrokenBy("LOOKUP JOIN", "EVAL language_code = 1 | LOOKUP JOIN languages_lookup ON language_code");
        assertBrokenBy("FORK", "FORK (WHERE title IS NOT NULL) (WHERE title IS NULL)");
        // FUSE reads every column through FIRST, which returns keyword, so the call fails type resolution before lineage.
        semanticChunks().error(
            "FROM semantic_chunks METADATA _id, _index, _score | FORK (WHERE title IS NOT NULL) (WHERE title IS NULL) | FUSE "
                + "| EVAL c = TOP_SEMANTIC_CHUNKS(body, \"q\")",
            containsString("first argument of [TOP_SEMANTIC_CHUNKS(body, \"q\")] must be [text]")
        );
    }

    public void testAfterAViewOrFromSubquery() {
        String call = " | EVAL c = TOP_SEMANTIC_CHUNKS(body, \"q\")";
        semanticChunks().addView("chunks_view", "FROM semantic_chunks")
            .error("FROM chunks_view, semantic_chunks" + call, containsString(brokenMessage("FROM", "body")));
        semanticChunks().error(
            "FROM semantic_chunks, (FROM semantic_chunks | WHERE title IS NOT NULL)" + call,
            containsString(brokenMessage("FROM", "body"))
        );
    }

    public void testNotASemanticTextField() {
        error(
            "EVAL c = TOP_SEMANTIC_CHUNKS(summary, \"q\")",
            "[TOP_SEMANTIC_CHUNKS] requires a semantic_text field, but [{}] is not a semantic_text field in the queried indices. "
                + "Use TOP_SNIPPETS for other text fields.",
            "summary"
        );
    }

    public void testMixedMappings() {
        EsIndex index = semanticChunksIndex().get();
        Map<String, FieldSemantics> semantics = new HashMap<>(index.fieldSemantics());
        semantics.put("body", new FieldSemantics("body", FieldSemantics.Role.MIXED, null, new TreeSet<>(), new TreeSet<>()));
        EsIndex mixed = new EsIndex(
            index.name(),
            index.mapping(),
            index.indexProperties(),
            index.originalIndices(),
            index.concreteIndices(),
            semantics
        );
        analyzer().minimumTransportVersion(minimumVersionAtLeast(SemanticChunksEsField.ESQL_TOP_SEMANTIC_CHUNKS))
            .addIndex(IndexResolution.valid(mixed))
            .error(
                "FROM semantic_chunks | EVAL c = TOP_SEMANTIC_CHUNKS(body, \"q\")",
                containsString(
                    "[TOP_SEMANTIC_CHUNKS] cannot use the stored chunks of [body]: it does not have the same semantic_text mapping "
                        + "in every queried index. Query only the semantic_text indices, or use TOP_SNIPPETS."
                )
            );
    }

    /** Checked before the field's mapping, because clusters before 9.5 do not report the inference flag in field caps. */
    public void testOlderNode() {
        analyzer().minimumTransportVersion(TransportVersionUtils.getPreviousVersion(SemanticChunksEsField.ESQL_TOP_SEMANTIC_CHUNKS))
            .addIndex(semanticChunksIndex())
            .error(
                "FROM semantic_chunks | EVAL c = TOP_SEMANTIC_CHUNKS(summary, \"q\")",
                containsString(
                    "[TOP_SEMANTIC_CHUNKS] requires every node of every queried cluster to support it, and at least one runs an older "
                        + "version."
                )
            );
    }

    public void testQueryMustBeANonBlankConstant() {
        String message = "[TOP_SEMANTIC_CHUNKS] query must be a non-null, non-blank constant string, found [{}].";
        error("EVAL c = TOP_SEMANTIC_CHUNKS(body, \"  \")", message, "\"  \"");
        error("EVAL c = TOP_SEMANTIC_CHUNKS(body, title)", message, "title");
    }

    /** The first failing check decides the error: lineage, then the field's mapping, then the query. */
    public void testChecksRunInOrder() {
        error(
            "MV_EXPAND summary | EVAL c = TOP_SEMANTIC_CHUNKS(summary, title)",
            "[TOP_SEMANTIC_CHUNKS] cannot be used after MV_EXPAND of [{}]",
            "summary"
        );
        error("EVAL c = TOP_SEMANTIC_CHUNKS(summary, title)", "[TOP_SEMANTIC_CHUNKS] requires a semantic_text field, but [{}]", "summary");
    }

    public void testErrorPointsAtTheCall() {
        semanticChunks().error(
            "FROM semantic_chunks | EVAL c = TOP_SEMANTIC_CHUNKS(summary, \"q\")",
            containsString("line 1:33: [TOP_SEMANTIC_CHUNKS] requires a semantic_text field")
        );
    }

    public void testInvalidOptions() {
        optionError("{\"num_chunks\": 0}", "'num_chunks' option must be an integer between 1 and 100, found [0]");
        optionError("{\"num_chunks\": 101}", "'num_chunks' option must be an integer between 1 and 100, found [101]");
        optionError("{\"order\": \"alphabetical\"}", "'order' option must be 'score' or 'none', found [alphabetical]");
        optionError("{\"num_words\": -1}", "'num_words' option must be a non-negative integer, found [-1]");
        optionError("{\"num_snippets\": 3}", "Invalid option [num_snippets]");
    }

    public void testFieldMustBeText() {
        semanticChunks().error(
            "FROM semantic_chunks | EVAL c = TOP_SEMANTIC_CHUNKS(title, \"dragons\")",
            containsString("first argument of [TOP_SEMANTIC_CHUNKS(title, \"dragons\")] must be [text], found value [title] type [keyword]")
        );
    }

    /** Each of {@code commands} between the index and a call on {@code argument} gives the call one chunk column. */
    private void assertChunks(String argument, String... commands) {
        for (String command : commands) {
            String query = "FROM semantic_chunks | " + command + " | EVAL c = TOP_SEMANTIC_CHUNKS(" + argument + ", \"dragons\")";
            LogicalPlan plan = semanticChunks().statement(query);
            assertThat(query, Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
            assertFalse(query, plan.anyMatch(p -> p.expressions().stream().anyMatch(e -> e.anyMatch(TopSemanticChunks.class::isInstance))));
            assertThat(query, Expressions.names(plan.output()), everyItem(not(startsWith("$$"))));
        }
    }

    private void assertBrokenBy(String command, String commands) {
        error(commands + " | EVAL c = TOP_SEMANTIC_CHUNKS(body, \"q\")", brokenMessage(command, "{}"), "body");
    }

    private static String brokenMessage(String command, String field) {
        return "[TOP_SEMANTIC_CHUNKS] cannot be used after ["
            + command
            + "], because ["
            + field
            + "] no longer holds the field of one document. Call it before ["
            + command
            + "], or use TOP_SNIPPETS.";
    }

    /** Asserts that {@code FROM semantic_chunks | commands} fails with {@code message}, where {@code {}} stands for {@code arg}. */
    private void error(String commands, String message, String arg) {
        semanticChunks().error("FROM semantic_chunks | " + commands, containsString(message.replace("{}", arg)));
    }

    private void optionError(String options, String expected) {
        semanticChunks().error(
            "FROM semantic_chunks | EVAL c = TOP_SEMANTIC_CHUNKS(body, \"dragons\", " + options + ")",
            containsString(expected)
        );
    }

    private TestAnalyzer semanticChunks() {
        return analyzer().minimumTransportVersion(minimumVersionAtLeast(SemanticChunksEsField.ESQL_TOP_SEMANTIC_CHUNKS))
            .addIndex(semanticChunksIndex())
            .addLanguagesLookup()
            .addEnrichPolicy("match", "languages", "language_code", "languages_idx", "mapping-languages.json")
            .addEnrichPolicy("match", "books", "book_no", "books_idx", "mapping-books.json")
            .addAnalysisTestsInferenceResolution();
    }

    private static IndexResolution semanticChunksIndex() {
        return loadMappingWithSemanticText("mapping-semantic_chunks.json", "semantic_chunks");
    }

    private static List<FieldAttribute> chunkColumns(LogicalPlan plan) {
        List<FieldAttribute> columns = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relation -> {
            for (var attribute : relation.output()) {
                if (attribute instanceof FieldAttribute field && field.field() instanceof SemanticChunksEsField) {
                    columns.add(field);
                }
            }
        });
        return columns;
    }

    private static FieldAttribute onlyChunkColumn(LogicalPlan plan) {
        List<FieldAttribute> columns = chunkColumns(plan);
        assertThat(columns, hasSize(1));
        return columns.getFirst();
    }

    private static <T extends LogicalPlan> T only(LogicalPlan plan, Class<T> type) {
        List<T> found = new ArrayList<>();
        plan.forEachDown(type, found::add);
        assertThat(found, hasSize(1));
        return found.getFirst();
    }
}
