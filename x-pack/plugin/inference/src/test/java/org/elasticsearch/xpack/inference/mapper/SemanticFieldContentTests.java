/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.mapper;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.DummyBlockLoaderContext;
import org.elasticsearch.index.mapper.InferenceMetadataFieldsMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.inference.InferenceString;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.inference.InferencePlugin;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.inference.mapper.OffsetSourceFieldMapper.OffsetSource;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextFieldTests.randomInferenceString;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextFieldTests.randomSemanticInput;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;

public class SemanticFieldContentTests extends MapperServiceTestCase {

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new InferencePlugin(Settings.EMPTY));
    }

    public void testNullValue() {
        SemanticFieldContent content = new SemanticFieldContent(null);
        assertNull(content.getMapValue(randomIntBetween(0, 10)));
        assertThrows(IndexOutOfBoundsException.class, () -> content.getChunkText(0, randomIntBetween(1, 10)));
    }

    public void testRandomListInput() throws IOException {
        for (int i = 0; i < 50; i++) {
            List<Object> inputs = randomList(1, 10, () -> randomSemanticInput(true));
            SemanticFieldContent content = new SemanticFieldContent(materialize(inputs));
            assertSemanticFieldContent(inputs, content);
        }
    }

    public void testRandomSingleInput() throws IOException {
        for (int i = 0; i < 10; i++) {
            Object input = randomSemanticInput(true);
            Object materialized = materialize(List.of(input)).getFirst();

            SemanticFieldContent content = new SemanticFieldContent(materialized);
            assertSemanticFieldContent(List.of(input), content);
        }
    }

    public void testGetChunkTextEdgeCases() {
        // Layout with "hello" and "world": indices 0-4 = "hello", 5 = separator, 6-10 = "world"
        SemanticFieldContent content = new SemanticFieldContent(List.of("hello", "world"));

        assertEquals("hello", content.getChunkText(0, 5));
        assertEquals("world", content.getChunkText(6, 11));

        IndexOutOfBoundsException separatorException = assertThrows(IndexOutOfBoundsException.class, () -> content.getChunkText(5, 6));
        assertThat(separatorException.getMessage(), containsString("refers to a separator character"));

        IndexOutOfBoundsException outOfBoundsException = assertThrows(IndexOutOfBoundsException.class, () -> content.getChunkText(11, 12));
        assertThat(outOfBoundsException.getMessage(), containsString("out of bounds"));

        IndexOutOfBoundsException crossesBoundaryException = assertThrows(
            IndexOutOfBoundsException.class,
            () -> content.getChunkText(0, 6)
        );
        assertThat(crossesBoundaryException.getMessage(), containsString("crosses a text value boundary"));
    }

    public void testGetChunkTextMapOnlyInput() throws IOException {
        SemanticFieldContent content = new SemanticFieldContent(materialize(List.of(randomInferenceString())));
        assertThrows(IndexOutOfBoundsException.class, () -> content.getChunkText(0, 1));
    }

    public void testResolveErrors() {
        SemanticFieldContent content = new SemanticFieldContent(List.of("hello", "world"));
        String fieldName = "my_field";

        // Missing object: index 0 is a text value, so getMapValue(0) returns null
        IllegalArgumentException missingObject = assertThrows(
            IllegalArgumentException.class,
            () -> content.resolve(new OffsetSource(fieldName, 0))
        );
        assertThat(missingObject.getMessage(), containsString("Missing object value at input index [0]"));

        // Out-of-bounds text offset propagates as IndexOutOfBoundsException
        assertThrows(IndexOutOfBoundsException.class, () -> content.resolve(new OffsetSource(fieldName, 100, 101)));
    }

    public void testLoadFromSourceIgnoresCopyToValues() throws IOException {
        assertLoadsOnlyDirectValues(SourceFieldMapper.Mode.STORED, false);
    }

    public void testLoadFromDocValuesIgnoresCopyToValues() throws IOException {
        assertLoadsOnlyDirectValues(SourceFieldMapper.Mode.SYNTHETIC, true);
    }

    /**
     * Loads the values of a field that also receives {@code copy_to} values, with the overload that takes a search execution context and
     * the one that takes a block loader context, and checks that both see only the field's own values.
     */
    private void assertLoadsOnlyDirectValues(SourceFieldMapper.Mode sourceMode, boolean originalValuesInDocValues) throws IOException {
        MapperService mapperService = createMapperService(currentFormatSettings(sourceMode), """
            {
              "_doc": {
                "properties": {
                  "body": { "type": "keyword", "copy_to": ["sem"] },
                  "other": { "type": "keyword", "copy_to": ["sem"] },
                  "sem": {
                    "type": "semantic_text",
                    "inference_id": "endpoint",
                    "model_settings": { "task_type": "sparse_embedding" }
                  }
                }
              }
            }
            """);
        var fieldType = (SemanticTextFieldMapper.SemanticTextFieldType) mapperService.fieldType("sem");
        var blContext = new DummyBlockLoaderContext.MapperServiceBlockLoaderContext(mapperService);
        assertThat(fieldType.readsOriginalValuesFromDocValues(blContext), equalTo(originalValuesInDocValues));
        assertThat("the loader's source paths include the copy_to sources", blContext.sourcePaths("sem"), hasItem("body"));

        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> {
            b.field("body", "alpha");
            b.field("other", "beta");
            b.array("sem", "gamma", "delta");
        }));
        Source source = originalValuesInDocValues ? Source.empty(XContentType.JSON) : Source.fromBytes(doc.source().originalBytes());
        assertBothLoads(mapperService, fieldType, blContext, doc, source, content -> {
            assertEquals("gamma", content.resolve(new OffsetSource("sem", 0, 5)));
            assertEquals("delta", content.resolve(new OffsetSource("sem", 6, 11)));
            // "alpha" and "beta" were copied in, so the offsets that would reach them are out of bounds
            assertThrows(IndexOutOfBoundsException.class, () -> content.resolve(new OffsetSource("sem", 12, 17)));
        });
    }

    /**
     * A {@code semantic_text} multi-field has no values of its own in {@code _source}: its chunk offsets point into its parent's values,
     * so both overloads must load those.
     */
    public void testLoadMultiFieldFromParentSource() throws IOException {
        MapperService mapperService = createMapperService(currentFormatSettings(SourceFieldMapper.Mode.STORED), Strings.format("""
            {
              "_doc": {
                "properties": {
                  "article": {
                    "type": "%s",
                    "fields": {
                      "semantic": {
                        "type": "semantic_text",
                        "inference_id": "endpoint",
                        "model_settings": { "task_type": "sparse_embedding" }
                      }
                    }
                  }
                }
              }
            }
            """, randomFrom("text", "keyword")));
        var fieldType = (SemanticTextFieldMapper.SemanticTextFieldType) mapperService.fieldType("article.semantic");
        var blContext = new DummyBlockLoaderContext.MapperServiceBlockLoaderContext(mapperService);
        assertFalse("the values are loaded from _source", fieldType.readsOriginalValuesFromDocValues(blContext));

        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.array("article", "gamma", "delta")));
        Source source = Source.fromBytes(doc.source().originalBytes());
        assertBothLoads(mapperService, fieldType, blContext, doc, source, content -> {
            assertEquals("gamma", content.resolve(new OffsetSource("article", 0, 5)));
            assertEquals("delta", content.resolve(new OffsetSource("article", 6, 11)));
        });
    }

    /**
     * Indexes the document, loads the field's content with the overload that takes a search execution context and with the one that
     * takes a block loader context, and runs the same assertions on both.
     */
    private void assertBothLoads(
        MapperService mapperService,
        MappedFieldType fieldType,
        MappedFieldType.BlockLoaderContext blContext,
        ParsedDocument doc,
        Source source,
        Consumer<SemanticFieldContent> assertions
    ) throws IOException {
        SearchExecutionContext searchContext = createSearchExecutionContext(mapperService);
        withLuceneIndex(mapperService, iw -> iw.addDocuments(doc.docs()), reader -> {
            LeafReaderContext leaf = reader.leaves().get(0);
            // The parent of the document's block is the last document
            int docId = leaf.reader().maxDoc() - 1;
            assertions.accept(SemanticFieldContent.load(fieldType, searchContext, leaf, source, docId));
            assertions.accept(SemanticFieldContent.load(fieldType, blContext, leaf, source, docId));
        });
    }

    private static Settings currentFormatSettings(SourceFieldMapper.Mode sourceMode) {
        return Settings.builder()
            .put(IndexMetadata.SETTING_INDEX_VERSION_CREATED.getKey(), IndexVersion.current())
            .put(InferenceMetadataFieldsMapper.USE_LEGACY_SEMANTIC_TEXT_FORMAT.getKey(), false)
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), sourceMode)
            .build();
    }

    /**
     * Converts each {@link InferenceString} in the input list to its xContent {@link Map} representation, simulating
     * the JSON round-trip that occurs when values are written to and read from {@code _source}.
     */
    private static List<Object> materialize(List<Object> inputs) throws IOException {
        List<Object> result = new ArrayList<>(inputs.size());
        for (Object input : inputs) {
            if (input instanceof InferenceString infString) {
                XContentBuilder builder = XContentFactory.jsonBuilder();
                infString.toXContent(builder, ToXContent.EMPTY_PARAMS);
                Map<String, Object> map = XContentHelper.convertToMap(BytesReference.bytes(builder), false, XContentType.JSON).v2();
                result.add(map);
            } else {
                result.add(input);
            }
        }
        return result;
    }

    private static void assertSemanticFieldContent(List<Object> inputs, SemanticFieldContent content) throws IOException {
        int i = 0;
        int cursor = 0;
        for (Object input : inputs) {
            if (input instanceof InferenceString infString) {
                Map<?, ?> mapValue = content.getMapValue(i);
                assertNotNull("expected map value at index " + i, mapValue);
                assertEquals(infString, parseInferenceStringValue(mapValue));

                Object resolvedValue = content.resolve(new OffsetSource("my_field", i));
                assertThat(resolvedValue, instanceOf(Map.class));
                assertEquals(infString, parseInferenceStringValue((Map<?, ?>) resolvedValue));
            } else {
                String expected = input.toString();
                int startOffset = cursor;
                int endOffset = cursor + expected.length();

                assertNull("expected no map value at index " + i, content.getMapValue(i));
                assertEquals(expected, content.getChunkText(startOffset, endOffset));

                Object resolvedValue = content.resolve(new OffsetSource("my_field", startOffset, endOffset));
                assertThat(resolvedValue, instanceOf(String.class));
                assertEquals(expected, resolvedValue);

                cursor += expected.length() + 1;
            }

            i++;
        }
    }

    private static InferenceString parseInferenceStringValue(Map<?, ?> map) {
        @SuppressWarnings("unchecked")
        Map<String, Object> stringKeyedMap = (Map<String, Object>) map;
        return SemanticTextUtils.parseInferenceStringValue(stringKeyedMap);
    }
}
