/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.elasticsearch.Build;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks.HighlightTags;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets.ChunkOptions;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets.Type;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * The {@code type} option of {@code TOP_SNIPPETS}: snapshot builds accept and validate it, release builds reject it like any other
 * unknown option, and it never reaches another node.
 */
public class TopSnippetsTypeTests extends ESTestCase {

    public void testDefaultTypeFollowsTheBuild() {
        Type expected = Build.current().isSnapshot() ? Type.AUTO : Type.LEXICAL;
        assertThat(snippets(null).type(), equalTo(expected));
        assertThat(snippets(options("num_snippets", 3)).type(), equalTo(expected));
    }

    public void testTypeValues() {
        assumeSemanticChunksCapability();
        for (Type type : List.of(Type.AUTO, Type.LEXICAL)) {
            TopSnippets snippets = snippets(options("type", type.name().toLowerCase(Locale.ROOT)));
            assertFalse(snippets.typeResolved().unresolved());
            assertThat(snippets.type(), equalTo(type));
        }
    }

    /** A constant field has no stored chunks. It must fail type resolution, before a caller can fold the call lexically. */
    public void testSemanticRejectsAConstantField() {
        assumeSemanticChunksCapability();
        assertThat(
            snippets(options("type", "semantic")).typeResolved().message(),
            equalTo("[TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of []: it is computed in the query.")
        );
    }

    /** Other fields are checked against the mapping by {@code ResolveTopSnippetsChunks}, so type resolution accepts them. */
    public void testSemanticResolvesForAField() {
        assumeSemanticChunksCapability();
        TopSnippets snippets = snippets(getFieldAttribute("body", DataType.KEYWORD), options("type", "semantic"));
        assertFalse(snippets.typeResolved().unresolved());
        assertThat(snippets.type(), equalTo(Type.SEMANTIC));
    }

    public void testUnknownTypeValue() {
        assumeSemanticChunksCapability();
        for (String value : List.of("bm25", "Lexical")) {
            assertThat(
                snippets(options("type", value)).typeResolved().message(),
                equalTo("'type' option must be 'auto', 'semantic', or 'lexical', found [" + value + "]")
            );
        }
    }

    /** An explicit null is not the same as leaving the option out: it must not slip through as an unvalidated, null type. */
    public void testNullTypeIsRejected() {
        assumeSemanticChunksCapability();
        assertThat(
            snippets(options("type", null)).typeResolved().message(),
            equalTo("'type' option must be 'auto', 'semantic', or 'lexical', found [null]")
        );
    }

    /** On release builds the error must be exactly the one an unknown option gets today, down to the list of allowed options. */
    public void testTypeIsAnUnknownOptionOnRelease() {
        assumeTrue("release builds only", Build.current().isSnapshot() == false);
        assertFalse(TopSnippets.ALLOWED_OPTIONS.containsKey("type"));
        String unknown = snippets(options("not_an_option", "lexical")).typeResolved().message();
        assertThat(unknown, equalTo("Invalid option [not_an_option] in [], expected one of " + TopSnippets.ALLOWED_OPTIONS.keySet()));
        for (String value : List.of("lexical", "auto", "semantic")) {
            assertThat(snippets(options("type", value)).typeResolved().message(), equalTo(unknown.replace("not_an_option", "type")));
        }
    }

    public void testChunkOptionsDefaults() {
        assertThat(snippets(null).chunkOptions(), equalTo(new ChunkOptions(5, true, 0)));
    }

    public void testChunkOptionsFromSnippetOptions() {
        assertThat(
            snippets(options("num_snippets", 7, "num_words", 20, "order", "none")).chunkOptions(),
            equalTo(new ChunkOptions(7, false, 20))
        );
        assertThat(snippets(options("order", "score")).chunkOptions(), equalTo(new ChunkOptions(5, true, 0)));
    }

    public void testNumWordsZeroKeepsWholeChunks() {
        assertThat(snippets(options("num_words", 0)).chunkOptions().numWords(), equalTo(0));
    }

    /** A null {@code num_words} is unset, as it is for lexical snippets, while an explicit 300 is a real cap. */
    public void testNumWordsNullIsUnsetAndExplicitDefaultIsACap() {
        assertThat(snippets(options("num_words", null)).chunkOptions().numWords(), equalTo(0));
        assertThat(snippets(options("num_words", 300)).chunkOptions().numWords(), equalTo(300));
    }

    public void testNumSnippetsHasNoUpperLimit() {
        TopSnippets snippets = snippets(options("num_snippets", 100_000));
        assertFalse(snippets.typeResolved().unresolved());
        assertThat(snippets.chunkOptions().numChunks(), equalTo(100_000));
    }

    /** Only the analyzer is lexical-only: the tag options wrap each chunk on the semantic method. */
    public void testLexicalOnlyOptions() {
        assertFalse(snippets(null).hasLexicalOnlyOptions());
        assertFalse(snippets(options("num_snippets", 3, "num_words", 10, "order", "none")).hasLexicalOnlyOptions());
        assertFalse(snippets(options("highlight", false)).hasLexicalOnlyOptions());
        assertFalse(snippets(options("highlight", true)).hasLexicalOnlyOptions());
        assertFalse(snippets(options("highlight", true, "pre_tag", "<b>", "post_tag", "</b>", "encoder", "html")).hasLexicalOnlyOptions());
        assertTrue(snippets(options("analyzer", "english")).hasLexicalOnlyOptions());
        assertTrue(snippets(options("highlight", true, "analyzer", "english")).hasLexicalOnlyOptions());
    }

    public void testNoChunkTagsWithoutHighlight() {
        assertThat(snippets(null).chunkTags(), nullValue());
        assertThat(snippets(options("num_snippets", 3)).chunkTags(), nullValue());
        assertThat(snippets(options("highlight", false)).chunkTags(), nullValue());
    }

    /** The tags default as they do for lexical snippets. */
    public void testChunkTagsDefaults() {
        assertThat(snippets(options("highlight", true)).chunkTags(), equalTo(new HighlightTags("<em>", "</em>", false)));
        assertThat(
            snippets(options("highlight", true, "encoder", "default")).chunkTags(),
            equalTo(new HighlightTags("<em>", "</em>", false))
        );
    }

    public void testChunkTagsFromOptions() {
        assertThat(
            snippets(options("highlight", true, "pre_tag", "[", "post_tag", "]")).chunkTags(),
            equalTo(new HighlightTags("[", "]", false))
        );
        assertThat(snippets(options("highlight", true, "pre_tag", "<b>")).chunkTags(), equalTo(new HighlightTags("<b>", "</em>", false)));
        assertThat(snippets(options("highlight", true, "encoder", "html")).chunkTags(), equalTo(new HighlightTags("<em>", "</em>", true)));
    }

    /** Lexical snippets print an explicit null tag as the text {@code null}, so the chunks do too, whichever method auto picks. */
    public void testNullChunkTagsAreTheTextNullAsInLexicalSnippets() {
        assertThat(
            snippets(options("highlight", true, "pre_tag", null, "post_tag", null)).chunkTags(),
            equalTo(new HighlightTags("null", "null", false))
        );
        assertThat(
            snippets(options("highlight", true, "pre_tag", null, "encoder", null)).chunkTags(),
            equalTo(new HighlightTags("null", "</em>", false))
        );
    }

    /** Any set {@code num_words} rules out stored chunks, {@code 0} and the lexical default included; a null one is unset. */
    public void testNumWordsSet() {
        assertFalse(snippets(null).numWordsSet());
        assertFalse(snippets(options("num_snippets", 3, "order", "none")).numWordsSet());
        assertFalse(snippets(options("num_words", null)).numWordsSet());
        assertTrue(snippets(options("num_words", 0)).numWordsSet());
        assertTrue(snippets(options("num_words", 10)).numWordsSet());
        assertTrue(snippets(options("num_words", 300)).numWordsSet());
    }

    /**
     * Older nodes reject the key, and the method is settled before a plan is serialized, so the key is dropped on the way out. The
     * receiving node falls back to the default: an explicit {@code lexical} arrives as {@code auto}. The {@code auto} assertions fail
     * on purpose once {@code type} is sent to nodes that understand it.
     */
    public void testTypeIsNotSerialized() {
        assumeSemanticChunksCapability();
        for (Type type : List.of(Type.AUTO, Type.LEXICAL)) {
            String value = type.name().toLowerCase(Locale.ROOT);
            TopSnippets original = snippets(options("num_snippets", 3, "type", value, "order", "none"));
            TopSnippets received = roundTrip(original);
            assertThat(received.options(), equalTo(options("num_snippets", 3, "order", "none")));
            assertThat(original.type(), equalTo(type));
            assertThat(received.type(), equalTo(Type.AUTO));
            TopSnippets typeOnly = roundTrip(snippets(options("type", value)));
            assertThat(typeOnly.options(), nullValue());
            assertThat(typeOnly.type(), equalTo(Type.AUTO));
        }
    }

    public void testOtherOptionsAreSerialized() {
        TopSnippets original = snippets(options("num_snippets", 3, "num_words", 25, "order", "none"));
        assertThat(roundTrip(original), equalTo(original));
    }

    public void testSemanticChunksCapabilityIsSnapshotOnly() {
        assertThat(semanticChunksCapabilityAdvertised(), equalTo(Build.current().isSnapshot()));
    }

    private static boolean semanticChunksCapabilityAdvertised() {
        return EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false).capabilities().contains("fn_top_snippets_semantic_chunks");
    }

    private static void assumeSemanticChunksCapability() {
        assumeTrue("requires capability fn_top_snippets_semantic_chunks", semanticChunksCapabilityAdvertised());
    }

    private static TopSnippets roundTrip(TopSnippets snippets) {
        return (TopSnippets) SerializationTestUtils.serializeDeserialize(
            (Expression) snippets,
            PlanStreamOutput::writeNamedWriteable,
            in -> in.readNamedWriteable(Expression.class)
        );
    }

    private static TopSnippets snippets(MapExpression options) {
        return snippets(Literal.keyword(Source.EMPTY, "some text"), options);
    }

    private static TopSnippets snippets(Expression field, MapExpression options) {
        return new TopSnippets(Source.EMPTY, field, Literal.keyword(Source.EMPTY, "query"), options);
    }

    /** Builds an options map from alternating names and {@link String}, {@link Integer}, {@link Boolean} or {@code null} values. */
    private static MapExpression options(Object... namesAndValues) {
        List<Expression> entries = new ArrayList<>();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            entries.add(Literal.keyword(Source.EMPTY, (String) namesAndValues[i]));
            Object value = namesAndValues[i + 1];
            entries.add(switch (value) {
                case null -> new Literal(Source.EMPTY, null, DataType.NULL);
                case String s -> Literal.keyword(Source.EMPTY, s);
                case Integer n -> new Literal(Source.EMPTY, n, DataType.INTEGER);
                case Boolean b -> new Literal(Source.EMPTY, b, DataType.BOOLEAN);
                default -> throw new IllegalArgumentException("unsupported option value [" + value + "]");
            });
        }
        return new MapExpression(Source.EMPTY, entries);
    }
}
