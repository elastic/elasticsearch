/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.Build;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.loadMappingWithSemanticText;
import static org.hamcrest.Matchers.containsString;

/**
 * Verification of the {@code type} option of {@code TOP_SNIPPETS}: snapshot builds accept {@code auto} and {@code lexical} on any
 * text field and {@code semantic} only where stored chunks exist (see {@link AnalyzerTopSnippetsChunksTests}), and release builds
 * reject the option like any unknown one and never return chunks.
 */
public class AnalyzerTopSnippetsTypeTests extends AnalyzerTestCase {
    public AnalyzerTopSnippetsTypeTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testAutoAndLexicalAreAccepted() {
        assumeSemanticChunksCapability();
        for (String type : List.of("auto", "lexical")) {
            books().query("FROM books | EVAL s = TOP_SNIPPETS(description, \"dragons\", {\"type\": \"" + type + "\"})");
        }
    }

    public void testSemanticRequiresASemanticTextField() {
        assumeSemanticChunksCapability();
        books().error(
            "FROM books | EVAL s = TOP_SNIPPETS(description, \"dragons\", {\"type\": \"semantic\"})",
            containsString(
                "line 1:23: [TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of [description]: "
                    + "it is not a semantic_text field."
            )
        );
    }

    public void testUnknownTypeValue() {
        assumeSemanticChunksCapability();
        books().error(
            "FROM books | EVAL s = TOP_SNIPPETS(description, \"dragons\", {\"type\": \"bm25\"})",
            containsString("'type' option must be 'auto', 'semantic', or 'lexical', found [bm25]")
        );
    }

    public void testNullTypeIsRejected() {
        assumeSemanticChunksCapability();
        books().error(
            "FROM books | EVAL s = TOP_SNIPPETS(description, \"dragons\", {\"type\": null})",
            containsString("'type' option must be 'auto', 'semantic', or 'lexical', found [null]")
        );
    }

    public void testNonStringTypeIsRejected() {
        assumeSemanticChunksCapability();
        books().error(
            "FROM books | EVAL s = TOP_SNIPPETS(description, \"dragons\", {\"type\": 1})",
            containsString("'type' option must be 'auto', 'semantic', or 'lexical', found [1]")
        );
    }

    public void testTypeIsAnUnknownOptionOnRelease() {
        assumeTrue("release builds only", Build.current().isSnapshot() == false);
        for (String type : List.of("auto", "lexical", "semantic")) {
            books().error(
                "FROM books | EVAL s = TOP_SNIPPETS(description, \"dragons\", {\"type\": \"" + type + "\"})",
                containsString(
                    "Invalid option [type] in [TOP_SNIPPETS(description, \"dragons\", {\"type\": \"" + type + "\"})], expected one of"
                )
            );
        }
    }

    public void testSemanticTextKeepsLexicalSnippetsOnRelease() {
        assumeTrue("release builds only", Build.current().isSnapshot() == false);
        LogicalPlan plan = analyzer().addIndex(loadMappingWithSemanticText("mapping-semantic_chunks.json", "semantic_chunks"))
            .query("FROM semantic_chunks | EVAL s = TOP_SNIPPETS(body, \"dragons\")");
        assertFalse(
            plan.anyMatch(
                p -> p instanceof EsRelation r
                    && r.output().stream().anyMatch(a -> a instanceof FieldAttribute f && f.field() instanceof SemanticChunksEsField)
            )
        );
        assertTrue(plan.anyMatch(p -> p.expressions().stream().anyMatch(e -> e.anyMatch(TopSnippets.class::isInstance))));
    }

    private static void assumeSemanticChunksCapability() {
        assumeTrue(
            "requires capability fn_top_snippets_semantic_chunks",
            EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false).capabilities().contains("fn_top_snippets_semantic_chunks")
        );
    }

    private TestAnalyzer books() {
        return analyzer().addIndex("books", "mapping-books.json");
    }
}
