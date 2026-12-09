/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks.HighlightTags;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.FieldSemantics;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plan.EsqlStatement;
import org.elasticsearch.xpack.esql.plan.LinkedIndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.ViewShadowRelation;
import org.elasticsearch.xpack.esql.view.ViewResolver;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsConstant;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.loadMappingWithSemanticText;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.semanticTextFields;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;

/**
 * Analysis of {@code TOP_SNIPPETS} on snapshot builds, where its {@code type} option picks how snippets are chosen. A call that
 * returns the stored chunks of a {@code semantic_text} field becomes a hidden chunk column of the index relation. Otherwise
 * {@code auto}, the default, keeps the lexical snippets, with a warning when the column holds a {@code semantic_text} field, and
 * {@code semantic} fails verification with the reason. The index is the {@code semantic_chunks} test mapping, where {@code body}
 * and {@code body_dense} are {@code semantic_text}, {@code summary} is {@code text} and {@code title} is {@code keyword}.
 */
public class AnalyzerTopSnippetsChunksTests extends AnalyzerTestCase {

    private static final String SEMANTIC = "{\"type\": \"semantic\"}";
    private static final String NUM_WORDS_REASON = "[num_words] does not apply to stored chunks, whose size is set by the field's "
        + "chunking_settings. Remove it to get the stored chunks, or set \"type\": \"lexical\" for snippets of a chosen size";

    public AnalyzerTopSnippetsChunksTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireSemanticChunksCapability() {
        assumeTrue(
            "requires capability fn_top_snippets_semantic_chunks",
            EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false).capabilities().contains("fn_top_snippets_semantic_chunks")
        );
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testCallBecomesAChunkColumnOfTheRelation() {
        LogicalPlan plan = semanticChunks().statement("""
            FROM semantic_chunks
            | EVAL c = TOP_SNIPPETS(body, "dragons", {"num_snippets": 3, "order": "none"})
            """);
        FieldAttribute column = onlyChunkColumn(plan);
        assertThat(column.name(), equalTo("$$body$chunks$1"));
        assertTrue(column.synthetic());
        assertThat(column.fieldName().string(), equalTo("body"));
        assertThat(column.source().text(), startsWith("TOP_SNIPPETS(body, \"dragons\""));
        SemanticChunksEsField field = (SemanticChunksEsField) column.field();
        assertThat(field.source(), equalTo(column.source()));
        assertThat(field.numChunks(), equalTo(3));
        assertFalse(field.scoreOrder());
        assertThat(field.tags(), nullValue());
        assertThat(field.queryText(), equalTo("dragons"));
        assertThat(field.queryBuilder(), nullValue());

        Alias c = only(plan, Eval.class).fields().getFirst();
        assertThat(((FieldAttribute) c.child()).id(), equalTo(column.id()));
        assertThat(Expressions.names(plan.output()), hasItem("c"));
        assertThat(Expressions.names(plan.output()), everyItem(not(startsWith("$$"))));
    }

    public void testAutoAndSemanticBothReturnChunks() {
        for (String options : List.of("{\"type\": \"auto\", \"num_snippets\": 2}", "{\"type\": \"semantic\", \"num_snippets\": 2}")) {
            LogicalPlan plan = semanticChunks().statement(
                "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"dragons\", " + options + ")"
            );
            assertThat(options, ((SemanticChunksEsField) onlyChunkColumn(plan).field()).numChunks(), equalTo(2));
        }
    }

    public void testDefaultOptions() {
        SemanticChunksEsField field = (SemanticChunksEsField) onlyChunkColumn(
            semanticChunks().statement("FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body_dense, \"dragons\")")
        ).field();
        assertThat(field.numChunks(), equalTo(5));
        assertTrue(field.scoreOrder());
        assertThat(field.tags(), nullValue());
    }

    public void testQueryParameterFoldsToConstant() {
        LogicalPlan plan = semanticChunks().query(
            "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, ?q)",
            new QueryParams(List.of(paramAsConstant("q", "dragons")))
        );
        assertThat(((SemanticChunksEsField) onlyChunkColumn(plan).field()).queryText(), equalTo("dragons"));
    }

    public void testEveryCallGetsItsOwnColumn() {
        LogicalPlan plan = semanticChunks().statement("""
            FROM semantic_chunks
            | EVAL a = TOP_SNIPPETS(body, "dragons"), b = TOP_SNIPPETS(body, "dragons")
            | WHERE TOP_SNIPPETS(body_dense, "bread") IS NOT NULL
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
            | FORK (EVAL c = TOP_SNIPPETS(body, "dragons")) (EVAL c = "none")
            | KEEP c
            """);
        assertThat(Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
        assertThat(Expressions.names(plan.output()), contains("c"));
    }

    public void testChunksInsideAView() {
        LogicalPlan plan = semanticChunks().addView("chunks_view", "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"dragons\")")
            .statement("FROM chunks_view | KEEP c");
        assertThat(Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
        assertThat(Expressions.names(plan.output()), contains("c"));
    }

    /** A lone view is replaced by its query, so the call still reads the index. */
    public void testChunksAfterALoneView() {
        LogicalPlan plan = semanticChunks().addView("chunks_view", "FROM semantic_chunks")
            .statement("FROM chunks_view | EVAL c = TOP_SNIPPETS(body, \"dragons\")");
        assertThat(Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
    }

    public void testChunksInsideAnInSubquery() {
        LogicalPlan plan = semanticChunks().statement("""
            FROM semantic_chunks
            | WHERE title IN (FROM semantic_chunks | WHERE TOP_SNIPPETS(body, "dragons") IS NOT NULL | KEEP title)
            """);
        assertThat(Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
        assertThat(calls(plan), empty());
    }

    public void testChunksInsideALetSubquery() {
        EsqlStatement statement = TEST_PARSER.createStatement("""
            LET chunks = (FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, "dragons") | KEEP title, c);
            FROM chunks
            | KEEP c
            """);
        LogicalPlan parsed = InSubqueryResolver.resolve(
            LetResolver.resolve(statement.plan(), statement.letBindings(), ViewResolver.DEFAULT_MAX_PLAN_NODES_COUNT)
        );
        LogicalPlan plan = semanticChunks().buildAnalyzer().analyze(parsed);
        assertThat(Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
        assertThat(Expressions.names(plan.output()), contains("c"));
    }

    /** A linked index, which shadows a view on another project, has field semantics of its own. */
    public void testChunksOfALinkedIndex() {
        LogicalPlan parsed = TEST_PARSER.parseQuery("FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"dragons\")")
            .transformUp(
                UnresolvedRelation.class,
                r -> new ViewShadowRelation(Source.EMPTY, "semantic_chunks", LinkedIndexPattern.Kind.OPTIONAL, "semantic_chunks")
            );
        LogicalPlan plan = analyzer().minimumTransportVersion(minimumVersionAtLeast(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN))
            .addLenientResolution(semanticChunksIndex().get())
            .buildAnalyzer()
            .analyze(parsed);
        assertThat(Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
    }

    public void testLexicalKeepsTheSnippetsWithoutTheType() {
        LogicalPlan plan = semanticChunks().statement(
            "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"dragons\", {\"type\": \"lexical\"}), "
                + "d = TOP_SNIPPETS(body, \"dragons\", {\"type\": \"lexical\", \"num_snippets\": 2})"
        );
        assertThat(chunkColumns(plan), empty());
        List<TopSnippets> calls = calls(plan);
        assertThat(calls, hasSize(2));
        assertThat(calls.get(0).children(), hasSize(2));
        assertTypeRemoved(calls.get(1));
        assertTrue(((MapExpression) calls.get(1).children().get(2)).containsKey("num_snippets"));
    }

    /** {@code analyzer} only applies to lexical snippets, so {@code auto} returns those, without a warning, highlighted or not. */
    public void testLexicalOnlyOptionsPickLexicalUnderAuto() {
        for (String options : List.of(
            "{\"analyzer\": \"standard\"}",
            "{\"highlight\": true, \"analyzer\": \"standard\"}",
            "{\"type\": \"auto\", \"highlight\": true, \"pre_tag\": \"[\", \"post_tag\": \"]\", \"analyzer\": \"standard\"}"
        )) {
            LogicalPlan plan = semanticChunks().statement(
                "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"dragons\", " + options + ")"
            );
            assertThat(options, chunkColumns(plan), empty());
            assertTypeRemoved(calls(plan).getFirst());
            assertWarnings();
        }
    }

    /** Also where only {@code SCORE} reads the call, which never evaluates it: the options are wrong either way. */
    public void testLexicalOnlyOptionsFailWithSemantic() {
        for (String options : List.of(
            "{\"type\": \"semantic\", \"analyzer\": \"standard\"}",
            "{\"type\": \"semantic\", \"highlight\": true, \"analyzer\": \"standard\"}"
        )) {
            for (String query : List.of(
                "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"dragons\", " + options + ")",
                "FROM semantic_chunks | EVAL s = SCORE(TOP_SNIPPETS(body, \"dragons\", " + options + "))",
                "FROM semantic_chunks | EVAL s = SCORE(TOP_SNIPPETS(body, \"dragons\", " + options + ") IS NOT NULL OR title IS NULL)"
            )) {
                semanticChunks().error(
                    query,
                    containsString(
                        "line 1:"
                            + (query.indexOf("TOP_SNIPPETS(") + 1)
                            + ": [TOP_SNIPPETS] with \"type\": \"semantic\" does not support [analyzer], which only applies to "
                            + "lexical snippets."
                    )
                );
            }
        }
    }

    /**
     * {@code highlight} applies to both methods: on the semantic one the column's config carries the tags, which {@code pre_tag},
     * {@code post_tag} and {@code encoder} set exactly as they do for lexical snippets, and the data node wraps each whole chunk in
     * them. The call still becomes the bare column, so late materialization can load it after a cut.
     */
    public void testHighlightPutsTheTagsInTheChunkColumn() {
        record Case(String options, HighlightTags tags) {}
        for (Case c : List.of(
            new Case("{\"highlight\": true}", new HighlightTags("<em>", "</em>", false)),
            new Case("{\"type\": \"auto\", \"highlight\": true, \"encoder\": \"html\"}", new HighlightTags("<em>", "</em>", true)),
            new Case("{\"type\": \"semantic\", \"highlight\": true}", new HighlightTags("<em>", "</em>", false)),
            new Case(
                "{\"type\": \"semantic\", \"highlight\": true, \"pre_tag\": \"[\", \"post_tag\": \"]\"}",
                new HighlightTags("[", "]", false)
            ),
            new Case(
                "{\"highlight\": true, \"pre_tag\": \"<b>\", \"encoder\": \"html\", \"num_snippets\": 2}",
                new HighlightTags("<b>", "</em>", true)
            ),
            new Case("{\"highlight\": true, \"pre_tag\": null, \"post_tag\": null}", new HighlightTags("null", "null", false))
        )) {
            LogicalPlan plan = semanticChunks().statement(
                "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"dragons\", " + c.options() + ")"
            );
            FieldAttribute column = onlyChunkColumn(plan);
            assertThat(c.options(), ((SemanticChunksEsField) column.field()).tags(), equalTo(c.tags()));
            assertThat(c.options(), ((FieldAttribute) only(plan, Eval.class).fields().getFirst().child()).id(), equalTo(column.id()));
            assertThat(c.options(), calls(plan), empty());
            assertWarnings();
        }
    }

    /**
     * Stored chunks keep the size the field's chunking settings gave them, so a set {@code num_words}, {@code 0} included, falls
     * back under {@code auto} to lexical snippets of that size, with a warning, and fails under {@code semantic}. Highlighting
     * does not change that.
     */
    public void testNumWordsRulesOutTheChunks() {
        for (String numWords : List.of("0", "10", "300")) {
            assertLexical(
                "EVAL c = TOP_SNIPPETS(body, \"q\", {\"num_snippets\": 2, \"num_words\": " + numWords + "})",
                "body",
                NUM_WORDS_REASON,
                true
            );
        }
        assertLexical(
            "EVAL c = TOP_SNIPPETS(body_dense, \"q\", {\"num_words\": 10, \"highlight\": true})",
            "body_dense",
            NUM_WORDS_REASON,
            true
        );
        LogicalPlan plan = semanticChunks().statement("FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"q\", {\"num_words\": 10})");
        TopSnippets call = calls(plan).getFirst();
        assertTrue("the fallback keeps num_words", ((MapExpression) call.children().get(2)).containsKey("num_words"));
        assertWarnings(
            "Line 1:33: [TOP_SNIPPETS] returns lexical snippets instead of the stored chunks of [body]: " + NUM_WORDS_REASON + "."
        );
    }

    /** Like every other fallback, {@code num_words} on a column that does not hold a semantic_text field falls back silently. */
    public void testNumWordsOnAFieldThatIsNotSemanticText() {
        assertLexical("EVAL c = TOP_SNIPPETS(summary, \"q\", {\"num_words\": 10})", "summary", NUM_WORDS_REASON, false);
        assertLexical("EVAL c = TOP_SNIPPETS(title, \"q\", {\"num_words\": 0})", "title", NUM_WORDS_REASON, false);
        assertLexical(
            "EVAL c = TOP_SNIPPETS(CONCAT(title, summary), \"q\", {\"num_words\": 10})",
            "CONCAT(title, summary)",
            NUM_WORDS_REASON,
            false
        );
    }

    /** A null {@code num_words} is unset, as it is for lexical snippets, so the call still returns the chunks. */
    public void testNullNumWordsKeepsTheChunks() {
        for (String options : List.of("{\"num_words\": null}", "{\"type\": \"semantic\", \"num_words\": null}")) {
            LogicalPlan plan = semanticChunks().statement(
                "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"dragons\", " + options + ")"
            );
            assertThat(options, Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
            assertWarnings();
        }
    }

    /** {@code num_words} comes after the analyzer, which still picks lexical snippets silently, or fails with its own error. */
    public void testNumWordsIsCheckedAfterTheAnalyzer() {
        String query = "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"q\", {\"analyzer\": \"standard\", \"num_words\": 10})";
        LogicalPlan plan = semanticChunks().statement(query);
        assertThat(chunkColumns(plan), empty());
        assertWarnings();
        semanticChunks().error(
            withTypeSemantic(query),
            containsString(
                "line 1:"
                    + (query.indexOf("TOP_SNIPPETS(") + 1)
                    + ": [TOP_SNIPPETS] with \"type\": \"semantic\" does not support [analyzer], which only applies to lexical snippets."
            )
        );
    }

    /** {@code num_words} is named before lineage, the field's mapping, the versions of the queried nodes and the query. */
    public void testNumWordsIsCheckedBeforeTheOtherReasons() {
        assertLexical("MV_EXPAND body | EVAL c = TOP_SNIPPETS(body, \"q\", {\"num_words\": 10})", "body", NUM_WORDS_REASON, true);
        assertLexical(
            "STATS n = COUNT(*) BY body | EVAL c = TOP_SNIPPETS(body, \"q\", {\"num_words\": 10})",
            "body",
            NUM_WORDS_REASON,
            true
        );
        assertLexical("EVAL c = TOP_SNIPPETS(body, title, {\"num_words\": 10})", "body", NUM_WORDS_REASON, true);
        assertLexical("EVAL c = TOP_SNIPPETS(body, \"  \", {\"num_words\": 10})", "body", NUM_WORDS_REASON, true);
        TestAnalyzer older = analyzer().minimumTransportVersion(
            TransportVersionUtils.getPreviousVersion(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN)
        ).addIndex(semanticChunksIndex());
        assertLexical(
            older,
            "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"q\", {\"num_words\": 10})",
            "body",
            NUM_WORDS_REASON,
            true
        );
    }

    /** A field that is not semantic_text keeps its lexical snippets and their term tags, silently. */
    public void testHighlightOnATextFieldStaysLexical() {
        for (String argument : List.of("summary", "title")) {
            LogicalPlan plan = semanticChunks().statement(
                "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(" + argument + ", \"dragons\", {\"highlight\": true, \"pre_tag\": \"[\"})"
            );
            assertThat(argument, chunkColumns(plan), empty());
            TopSnippets call = calls(plan).getFirst();
            assertTrue(argument, ((MapExpression) call.children().get(2)).containsKey("pre_tag"));
            assertWarnings();
        }
    }

    /**
     * {@code highlight} no longer decides the method, so a call that cannot return chunks falls back to lexical snippets and their
     * term tags with the usual warning under {@code auto}, and fails with the reason under {@code semantic}.
     */
    public void testHighlightWithAFallbackReason() {
        String commands = "FROM semantic_chunks | STATS n = COUNT(*) BY body | EVAL c = TOP_SNIPPETS(body, \"q\", {\"highlight\": true";
        int column = commands.indexOf("TOP_SNIPPETS(") + 1;
        LogicalPlan plan = semanticChunks().statement(commands + "})");
        assertThat(chunkColumns(plan), empty());
        TopSnippets call = calls(plan).getFirst();
        assertTrue(((MapExpression) call.children().get(2)).containsKey("highlight"));
        assertTypeRemoved(call);
        assertWarnings(
            "Line 1:"
                + column
                + ": [TOP_SNIPPETS] returns lexical snippets instead of the stored chunks of [body]: "
                + brokenReason("STATS")
                + "."
        );

        semanticChunks().error(
            commands + ", \"type\": \"semantic\"})",
            containsString(
                "line 1:"
                    + column
                    + ": [TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of [body]: "
                    + brokenReason("STATS")
                    + "."
            )
        );
    }

    /** A highlighted call that only {@code SCORE} reads resolves like any other: its column carries the tags. */
    public void testHighlightedCallThatOnlyScoreReads() {
        for (String options : List.of("{\"highlight\": true}", "{\"type\": \"semantic\", \"highlight\": true}")) {
            LogicalPlan plan = semanticChunks().statement(
                "FROM semantic_chunks | EVAL s = SCORE(TOP_SNIPPETS(body, \"dragons\", " + options + ") IS NOT NULL OR title IS NULL)"
            );
            assertThat(options, Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
            assertThat(options, calls(plan), empty());
            assertThat(
                options,
                ((SemanticChunksEsField) onlyChunkColumn(plan).field()).tags(),
                equalTo(new HighlightTags("<em>", "</em>", false))
            );
        }
    }

    /** A column that does not hold a semantic_text field falls back silently under {@code auto}. */
    public void testComputedArgument() {
        assertLexical("EVAL x = CONCAT(title, \"\") | EVAL c = TOP_SNIPPETS(x, \"q\")", "x", "it is computed in the query", false);
        assertLexical(
            "ENRICH books ON title | EVAL c = TOP_SNIPPETS(description, \"q\")",
            "description",
            "it is computed in the query",
            false
        );
        assertLexical(
            "EVAL c = TOP_SNIPPETS(CONCAT(title, summary), \"q\")",
            "CONCAT(title, summary)",
            "it is computed in the query",
            false
        );
    }

    public void testAfterMvExpandOfTheField() {
        assertLexical(
            "MV_EXPAND body | EVAL c = TOP_SNIPPETS(body, \"q\")",
            "body",
            "MV_EXPAND splits the values of one document over several rows. Call it before MV_EXPAND",
            true
        );
    }

    /** Commands that merge or multiply rows, named as the user wrote them even where the plan node is an Aggregate. */
    public void testAfterCommandsThatMergeRows() {
        assertBrokenBy("STATS", "STATS n = COUNT(*) BY body", true);
        assertBrokenBy("LOOKUP JOIN", "EVAL language_code = 1 | LOOKUP JOIN languages_lookup ON language_code", true);
        assertBrokenBy("FORK", "FORK (WHERE title IS NOT NULL) (WHERE title IS NULL)", true);
        // FUSE reads every column through FIRST, which keeps the field of one document, so the fallback warns.
        assertLexical(
            semanticChunks(),
            "FROM semantic_chunks METADATA _id, _index, _score | FORK (WHERE title IS NOT NULL) (WHERE title IS NULL) | LIMIT 10 "
                + "| FUSE "
                + "| EVAL c = TOP_SNIPPETS(body, \"q\")",
            "body",
            brokenReason("FUSE"),
            true
        );
        // A rename after FUSE still reads the field FUSE kept.
        assertLexical(
            semanticChunks(),
            "FROM semantic_chunks METADATA _id, _index, _score | FORK (WHERE title IS NOT NULL) (WHERE title IS NULL) | LIMIT 10 "
                + "| FUSE "
                + "| RENAME body AS b "
                + "| EVAL c = TOP_SNIPPETS(b, \"q\")",
            "b",
            brokenReason("FUSE"),
            true
        );
    }

    public void testAfterAViewOrFromSubquery() {
        String call = " | EVAL c = TOP_SNIPPETS(body, \"q\")";
        assertLexical(
            semanticChunks().addView("chunks_view", "FROM semantic_chunks"),
            "FROM chunks_view, semantic_chunks" + call,
            "body",
            brokenReason("FROM"),
            true
        );
        assertLexical(
            semanticChunks(),
            "FROM semantic_chunks, (FROM semantic_chunks | WHERE title IS NOT NULL)" + call,
            "body",
            brokenReason("FROM"),
            true
        );
    }

    /** The field semantics of a lookup index tell that the joined column holds a semantic_text field. */
    public void testFieldOfALookupIndex() {
        EsIndex lookup = TestAnalyzer.loadMapping("mapping-semantic_chunks.json", "chunks_lookup", IndexMode.LOOKUP).get();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN))
            .addIndex(TestAnalyzer.loadMapping("mapping-semantic_chunks.json", "semantic_chunks"))
            .addLookupIndex("chunks_lookup", IndexResolution.valid(withFieldSemantics(lookup, semanticChunksFieldSemantics())));
        assertLexical(
            analyzer,
            "FROM semantic_chunks | LOOKUP JOIN chunks_lookup ON title | EVAL c = TOP_SNIPPETS(body_dense, \"q\")",
            "body_dense",
            brokenReason("LOOKUP JOIN"),
            true
        );
    }

    public void testNotASemanticTextField() {
        assertLexical("EVAL c = TOP_SNIPPETS(summary, \"q\")", "summary", "it is not a semantic_text field", false);
        assertLexical("EVAL c = TOP_SNIPPETS(title, \"q\")", "title", "it is not a semantic_text field", false);
    }

    /** semantic_text in some of the queried indices warns; a mix of other text types is no semantic_text field at all. */
    public void testMixedMappings() {
        assertMixed(
            "it is not a semantic_text field in every queried index. Query only the semantic_text indices",
            true,
            caps("semantic_text", true),
            caps("text", false)
        );
        assertMixed("it is not a semantic_text field", false, caps("text", false), caps("keyword", false));
    }

    /** {@code body} mapped as {@code caps} in the queried indices, as field caps would merge them. */
    private void assertMixed(String reason, boolean warns, IndexFieldCapabilities... caps) {
        EsIndex index = semanticChunksIndex().get();
        Map<String, FieldSemantics> semantics = new HashMap<>(index.fieldSemantics());
        semantics.put("body", FieldSemantics.from("body", List.of(caps)));
        assertThat(semantics.get("body").role(), equalTo(FieldSemantics.Role.MIXED));
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN))
            .addIndex(IndexResolution.valid(withFieldSemantics(index, semantics)));
        assertLexical(analyzer, "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"q\")", "body", reason, warns);
    }

    private static IndexFieldCapabilities caps(String type, boolean inference) {
        return new IndexFieldCapabilities(
            "body",
            type,
            false,
            true,
            false,
            inference,
            false,
            null,
            null,
            Map.of(),
            null,
            0,
            false,
            false,
            false
        );
    }

    /** Checked after the field's mapping, so a text field on an older cluster stays silent. */
    public void testOlderNode() {
        TestAnalyzer older = analyzer().minimumTransportVersion(
            TransportVersionUtils.getPreviousVersion(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN)
        ).addIndex(semanticChunksIndex());
        assertLexical(
            older,
            "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"q\")",
            "body",
            "at least one queried node or cluster runs a version that cannot return them",
            true
        );
        assertLexical(
            older,
            "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(summary, \"q\")",
            "summary",
            "it is not a semantic_text field",
            false
        );
    }

    public void testQueryMustBeANonBlankConstant() {
        String reason = "the query must be a non-null, non-blank constant string, found [{}]";
        assertLexical("EVAL c = TOP_SNIPPETS(body, \"  \")", "body", reason.replace("{}", "\"  \""), true);
        assertLexical("EVAL c = TOP_SNIPPETS(body, title)", "body", reason.replace("{}", "title"), true);
    }

    /** Snapshot behavior: a query read from an EVAL is no constant where the method is settled, so {@code auto} falls back. */
    public void testQueryFromAnEvalIsNotAConstant() {
        assertLexical(
            "EVAL q = \"dragons\" | EVAL c = TOP_SNIPPETS(body, q)",
            "body",
            "the query must be a non-null, non-blank constant string, found [q]",
            true
        );
    }

    /** The first failing check decides: lineage, then the field's mapping, then the query. */
    public void testChecksRunInOrder() {
        assertLexical(
            "MV_EXPAND summary | EVAL c = TOP_SNIPPETS(summary, title)",
            "summary",
            "MV_EXPAND splits the values of one document over several rows. Call it before MV_EXPAND",
            false
        );
        assertLexical("EVAL c = TOP_SNIPPETS(summary, title)", "summary", "it is not a semantic_text field", false);
    }

    /** The query is only folded once every other check passed, so a query that fails to fold does not hide their reason. */
    public void testQueryThatFailsToFoldIsNotFoldedForAnIneligibleField() {
        assertLexical("EVAL c = TOP_SNIPPETS(summary, REPEAT(\"a\", -1))", "summary", "it is not a semantic_text field", false);
        assertLexical(
            "MV_EXPAND body | EVAL c = TOP_SNIPPETS(body, REPEAT(\"a\", -1))",
            "body",
            "MV_EXPAND splits the values of one document over several rows. Call it before MV_EXPAND",
            true
        );
    }

    /**
     * A call that only {@code SCORE} reads resolves like any other. Whether anything evaluates its column is settled on the
     * optimized plan, where the embeddings are requested ({@code QueryBuilderResolverTests}).
     */
    public void testCallThatOnlyScoreReads() {
        for (String options : List.of("", ", " + SEMANTIC)) {
            LogicalPlan plan = semanticChunks().statement(
                "FROM semantic_chunks | EVAL s = SCORE(TOP_SNIPPETS(body, \"dragons\"" + options + ") IS NOT NULL OR title IS NULL)"
            );
            assertThat(options, Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
            assertThat(options, calls(plan), empty());
        }
    }

    /** A fallback warning inside a view gives the call's position in the view, as verifier errors do. */
    public void testFallbackWarningInAViewNamesTheView() {
        String view = "FROM semantic_chunks | MV_EXPAND body | EVAL c = TOP_SNIPPETS(body, \"q\")";
        LogicalPlan plan = semanticChunks().addView("chunks_view", view).statement("FROM chunks_view | KEEP c");
        assertThat(chunkColumns(plan), empty());
        assertWarnings(
            "Line 1:"
                + (view.indexOf("TOP_SNIPPETS(") + 1)
                + " (in view [chunks_view]): [TOP_SNIPPETS] returns lexical snippets instead of the stored chunks of [body]: "
                + "MV_EXPAND splits the values of one document over several rows. Call it before MV_EXPAND."
        );
    }

    public void testFillNullOfAnotherColumnKeepsTheLineage() {
        assertChunks(
            "body",
            "FILLNULL \"\" ON title",
            "FILLNULL DEFAULT ON title",
            "FILLNULL \"x\" ON summary",
            "FILLNULL NULL ON body",
            "FILLNULL \"\" ON title | FILLNULL \"\" ON summary"
        );
        LogicalPlan plan = semanticChunks().statement(
            "FROM semantic_chunks | FILLNULL \"\" ON title | WHERE TOP_SNIPPETS(body, \"dragons\") IS NOT NULL"
        );
        assertThat(Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
    }

    public void testFillNullAfterTheCallLeavesTheChunkColumnAlone() {
        LogicalPlan plan = semanticChunks().statement(
            "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"dragons\") | FILLNULL \"\" ON title, c"
        );
        assertThat(Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
    }

    public void testFillNullOfTheArgumentComputesIt() {
        assertLexical("FILLNULL \"\" ON body | EVAL c = TOP_SNIPPETS(body, \"q\")", "body", "it is computed in the query", true);
        assertLexical("FILLNULL \"\" ON * | EVAL c = TOP_SNIPPETS(body, \"q\")", "body", "it is computed in the query", true);
        assertLexical("FILLNULL \"\" ON body | WHERE TOP_SNIPPETS(body, \"q\") IS NOT NULL", "body", "it is computed in the query", true);
    }

    public void testColumnMetadataDoesNotDescribeTheChunkColumnAsTheField() {
        // The chunk column carries the field's name, but it holds computed chunks: DESCRIBE calls it computed, so must _meta.
        for (String tail : List.of(
            "EVAL c = TOP_SNIPPETS(body, \"dragons\") | KEEP c",
            "EVAL body = TOP_SNIPPETS(body, \"dragons\") | KEEP body"
        )) {
            LogicalPlan plan = semanticChunks().statement("FROM semantic_chunks | " + tail);
            Attribute column = plan.output().getFirst();

            Map<NameId, ColumnDescription> descriptions = ColumnDescription.collect(
                plan,
                List.of(semanticChunksIndex()),
                FoldContext.small()
            );

            assertThat(tail, descriptions.get(column.id()).toColumnMetadata(), equalTo(Map.of("origin", "computed")));
        }
    }

    public void testColumnMetadataStillDescribesTheSemanticTextFieldItself() {
        LogicalPlan plan = semanticChunks().statement("FROM semantic_chunks | EVAL c = body | KEEP c");

        Map<NameId, ColumnDescription> descriptions = ColumnDescription.collect(plan, List.of(semanticChunksIndex()), FoldContext.small());

        Map<String, Object> meta = descriptions.get(plan.output().getFirst().id()).toColumnMetadata();
        assertThat(meta.get("role"), equalTo("semantic"));
        assertThat(meta.get("field"), equalTo("body"));
    }

    /** Each of {@code commands} between the index and a call on {@code argument} gives the call one chunk column, for both types. */
    private void assertChunks(String argument, String... commands) {
        for (String command : commands) {
            for (String options : List.of("", ", " + SEMANTIC)) {
                String query = "FROM semantic_chunks | "
                    + command
                    + " | EVAL c = TOP_SNIPPETS("
                    + argument
                    + ", \"dragons\""
                    + options
                    + ")";
                LogicalPlan plan = semanticChunks().statement(query);
                assertThat(query, Expressions.names(chunkColumns(plan)), contains("$$body$chunks$1"));
                assertThat(query, calls(plan), empty());
                assertThat(query, Expressions.names(plan.output()), everyItem(not(startsWith("$$"))));
            }
        }
    }

    private void assertBrokenBy(String command, String commands, boolean warns) {
        assertLexical(commands + " | EVAL c = TOP_SNIPPETS(body, \"q\")", "body", brokenReason(command), warns);
    }

    private static String brokenReason(String command) {
        return "[" + command + "] no longer maps each row to one document. Call it before [" + command + "]";
    }

    private void assertLexical(String commands, String argument, String reason, boolean warns) {
        assertLexical(semanticChunks(), "FROM semantic_chunks | " + commands, argument, reason, warns);
    }

    /**
     * Asserts that the only {@code TOP_SNIPPETS} call of {@code query}, which has no {@code type}, keeps lexical snippets under
     * {@code auto}, warning with {@code reason} if {@code warns}, and fails with {@code reason} under {@code semantic}.
     */
    private void assertLexical(TestAnalyzer analyzer, String query, String argument, String reason, boolean warns) {
        int column = query.indexOf("TOP_SNIPPETS(") + 1;
        LogicalPlan plan = analyzer.statement(query);
        assertThat(query, chunkColumns(plan), empty());
        assertThat(query, calls(plan), hasSize(1));
        if (warns) {
            assertWarnings(
                "Line 1:"
                    + column
                    + ": [TOP_SNIPPETS] returns lexical snippets instead of the stored chunks of ["
                    + argument
                    + "]: "
                    + reason
                    + "."
            );
        } else {
            assertWarnings();
        }

        analyzer.error(
            withTypeSemantic(query),
            containsString(
                "line 1:"
                    + column
                    + ": [TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of ["
                    + argument
                    + "]: "
                    + reason
                    + "."
            )
        );
    }

    /** {@code query} with {@code "type": "semantic"} added to the options of its only call, or as its options if it has none. */
    private static String withTypeSemantic(String query) {
        int start = query.indexOf("TOP_SNIPPETS(");
        int end = callEnd(query, start);
        int options = query.indexOf('{', start);
        if (options < 0 || options > end) {
            return query.substring(0, end) + ", " + SEMANTIC + query.substring(end);
        }
        return query.substring(0, options + 1) + "\"type\": \"semantic\", " + query.substring(options + 1);
    }

    /** The index of the parenthesis that closes the call starting at {@code start}. */
    private static int callEnd(String query, int start) {
        int depth = 0;
        for (int i = query.indexOf('(', start); i < query.length(); i++) {
            char c = query.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')' && --depth == 0) {
                return i;
            }
        }
        throw new AssertionError("unbalanced call in [" + query + "]");
    }

    private static void assertTypeRemoved(TopSnippets call) {
        if (call.children().size() > 2) {
            assertFalse(call.toString(), ((MapExpression) call.children().get(2)).containsKey("type"));
        }
    }

    private TestAnalyzer semanticChunks() {
        return analyzer().minimumTransportVersion(minimumVersionAtLeast(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN))
            .addIndex(semanticChunksIndex())
            .addLanguagesLookup()
            .addEnrichPolicy("match", "languages", "language_code", "languages_idx", "mapping-languages.json")
            .addEnrichPolicy("match", "books", "book_no", "books_idx", "mapping-books.json")
            .addAnalysisTestsInferenceResolution();
    }

    private static IndexResolution semanticChunksIndex() {
        return loadMappingWithSemanticText("mapping-semantic_chunks.json", "semantic_chunks");
    }

    private static Map<String, FieldSemantics> semanticChunksFieldSemantics() {
        return semanticTextFields(AnalyzerTopSnippetsChunksTests.class.getResourceAsStream("/index/mappings/mapping-semantic_chunks.json"));
    }

    private static EsIndex withFieldSemantics(EsIndex index, Map<String, FieldSemantics> semantics) {
        return new EsIndex(
            index.name(),
            index.mapping(),
            index.indexProperties(),
            index.originalIndices(),
            index.concreteIndices(),
            semantics
        );
    }

    private static List<TopSnippets> calls(LogicalPlan plan) {
        List<TopSnippets> calls = new ArrayList<>();
        plan.forEachDown(node -> node.forEachExpression(TopSnippets.class, calls::add));
        return calls;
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
