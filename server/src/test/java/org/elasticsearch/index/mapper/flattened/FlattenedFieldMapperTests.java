/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.flattened;

import org.apache.lucene.document.Document;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.MultiTerms;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.BlockSourceReader;
import org.elasticsearch.index.mapper.ColumnarNullPolicy;
import org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.DummyBlockLoaderContext;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.FieldNamesFieldMapper;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperTestCase;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.TestBlock;
import org.elasticsearch.index.mapper.TimeSeriesRoutingHashFieldMapper;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper.KeyedFlattenedFieldType;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper.RootFlattenedFieldType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.WildcardFieldMaskingReader;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.junit.AssumptionViolatedException;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

import static org.apache.lucene.tests.analysis.BaseTokenStreamTestCase.assertTokenStreamContents;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class FlattenedFieldMapperTests extends MapperTestCase {

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        b.field("type", "flattened");
    }

    @Override
    protected Object getSampleValueForDocument() {
        return Map.of("key", "value");
    }

    @Override
    protected Object getSampleObjectForDocument() {
        return getSampleValueForDocument();
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerConflictCheck("doc_values", b -> b.field("doc_values", false));
        checker.registerConflictCheck("index", b -> b.field("index", false));
        checker.registerConflictCheck("index_options", b -> b.field("index_options", "freqs"));
        checker.registerConflictCheck("null_value", b -> b.field("null_value", "foo"));
        checker.registerConflictCheck("similarity", b -> b.field("similarity", "boolean"));
        checker.registerConflictCheck("time_series_dimensions", b -> b.field("time_series_dimensions", List.of("one", "two")));
        checker.registerConflictCheck("preserve_leaf_arrays", b -> b.field("preserve_leaf_arrays", "exact"));

        checker.registerUpdateCheck(
            "eager_global_ordinals",
            b -> b.field("eager_global_ordinals", true),
            m -> assertTrue(m.fieldType().eagerGlobalOrdinals())
        );
        checker.registerUpdateCheck(
            "ignore_above",
            b -> b.field("ignore_above", 256),
            m -> assertEquals(256, ((FlattenedFieldMapper) m).fieldType().ignoreAbove().get())
        );
        checker.registerUpdateCheck(
            "split_queries_on_whitespace",
            b -> b.field("split_queries_on_whitespace", true),
            m -> assertEquals("_whitespace", m.fieldType().getTextSearchInfo().searchAnalyzer().name())
        );
        checker.registerUpdateCheck(
            "depth_limit",
            b -> b.field("depth_limit", 10),
            m -> assertEquals(10, ((FlattenedFieldMapper) m).depthLimit())
        );
        checker.registerUpdateCheck("properties", b -> {
            b.startObject("properties");
            b.startObject("host").field("type", "keyword").endObject();
            b.endObject();
        }, m -> assertNotNull(((FlattenedFieldMapper) m).fieldType().getChildFieldType("host")));
        checker.registerUpdateCheck("passthrough", b -> {
            b.startObject("passthrough").field("priority", 5).endObject();
            b.startObject("properties").startObject("status").field("type", "keyword").endObject().endObject();
        }, m -> assertTrue(((FlattenedFieldMapper) m).isPassthrough()));
    }

    @Override
    protected void assertExistsQuery(MappedFieldType fieldType, Query query, LuceneDocument fields) {
        if (fieldType.hasDocValues()) {
            assertThat(query, instanceOf(FieldExistsQuery.class));
            FieldExistsQuery fieldExistsQuery = (FieldExistsQuery) query;
            assertEquals("field._keyed", fieldExistsQuery.getField());
        } else {
            super.assertExistsQuery(fieldType, query, fields);
        }
    }

    public void testExistsQueryDocValuesDisabled() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("doc_values", false);
        }));
        assertExistsQuery(mapperService);
    }

    public void testExistsQueryMatchesDocuments() throws IOException {
        boolean indexed = randomBoolean();
        boolean docValues = indexed ? randomBoolean() : true;
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("index", indexed);
            b.field("doc_values", docValues);
        }));
        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(
                mapperService.documentMapper().parse(source(b -> b.startObject("field").field("key", "value").endObject())).rootDoc()
            );
            iw.addDocument(mapperService.documentMapper().parse(source(b -> b.nullField("field"))).rootDoc());
        }, reader -> {
            IndexSearcher searcher = newSearcher(reader);
            MappedFieldType ft = mapperService.fieldType("field");
            Query existsQuery = ft.existsQuery(null);
            assertEquals(1, searcher.count(existsQuery));
        });
    }

    @Override
    protected boolean supportsStoredFields() {
        return false;
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return false;
    }

    public void testDefaults() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").field("key", "value").endObject()));

        // Check the root fields.
        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(2, fields.size());

        assertEquals("field", fields.get(0).name());
        assertEquals(new BytesRef("value"), fields.get(0).binaryValue());
        assertFalse(fields.get(0).fieldType().stored());
        assertTrue(fields.get(0).fieldType().omitNorms());
        assertEquals(DocValuesType.NONE, fields.get(0).fieldType().docValuesType());

        assertEquals("field", fields.get(1).name());
        assertEquals(new BytesRef("value"), fields.get(1).binaryValue());
        assertEquals(DocValuesType.SORTED_SET, fields.get(1).fieldType().docValuesType());

        // Check the keyed fields.
        List<IndexableField> keyedFields = parsedDoc.rootDoc().getFields("field._keyed");
        assertEquals(2, keyedFields.size());

        assertEquals("field._keyed", keyedFields.get(0).name());
        assertEquals(new BytesRef("key\0value"), keyedFields.get(0).binaryValue());
        assertFalse(keyedFields.get(0).fieldType().stored());
        assertTrue(keyedFields.get(0).fieldType().omitNorms());
        assertEquals(DocValuesType.NONE, keyedFields.get(0).fieldType().docValuesType());

        assertEquals("field._keyed", keyedFields.get(1).name());
        assertEquals(new BytesRef("key\0value"), keyedFields.get(1).binaryValue());
        assertEquals(DocValuesType.SORTED_SET, keyedFields.get(1).fieldType().docValuesType());

        // Check that there is no 'field names' field.
        List<IndexableField> fieldNamesFields = parsedDoc.rootDoc().getFields(FieldNamesFieldMapper.NAME);
        assertEquals(0, fieldNamesFields.size());
    }

    public void testBinaryDocValuesType() throws Exception {
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), true).build(),
            fieldMapping(this::minimalMapping)
        ).documentMapper();
        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").field("key", "value").endObject()));

        // Check the root fields.
        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(2, fields.size());

        assertEquals("field", fields.get(1).name());
        assertEquals(new BytesRef("value"), fields.get(1).binaryValue());
        assertEquals(DocValuesType.BINARY, fields.get(1).fieldType().docValuesType());

        // Check the keyed fields.
        List<IndexableField> keyedFields = parsedDoc.rootDoc().getFields("field._keyed");
        assertEquals(2, keyedFields.size());

        assertEquals("field._keyed", keyedFields.get(1).name());
        assertEquals(new BytesRef("key\0value"), keyedFields.get(1).binaryValue());
        assertEquals(DocValuesType.BINARY, keyedFields.get(1).fieldType().docValuesType());
    }

    public void testNotDimension() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        FlattenedFieldMapper.RootFlattenedFieldType ft = (FlattenedFieldMapper.RootFlattenedFieldType) mapperService.fieldType("field");
        assertFalse(ft.isDimension());
    }

    public void testDimension() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimensions", List.of("key1", "key2", "field3.key3"));
        }));

        FlattenedFieldMapper.RootFlattenedFieldType ft = (FlattenedFieldMapper.RootFlattenedFieldType) mapperService.fieldType("field");
        assertTrue(ft.isDimension());
    }

    public void testDimensionAndIgnoreAbove() {
        Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimensions", List.of("key1", "key2", "field3.key3")).field("ignore_above", 5);
        })));
        assertThat(
            e.getCause().getMessage(),
            containsString("Field [ignore_above] cannot be set in conjunction with field [time_series_dimensions]")
        );
    }

    public void testDimensionIndexedAndDocvalues() {
        {
            Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
                minimalMapping(b);
                b.field("time_series_dimensions", List.of("key1", "key2", "field3.key3")).field("index", false).field("doc_values", false);
            })));
            assertThat(
                e.getCause().getMessage(),
                containsString("Field [time_series_dimensions] requires that [index] and [doc_values] are true")
            );
        }
        {
            Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
                minimalMapping(b);
                b.field("time_series_dimensions", List.of("key1", "key2", "field3.key3")).field("index", true).field("doc_values", false);
            })));
            assertThat(
                e.getCause().getMessage(),
                containsString("Field [time_series_dimensions] requires that [index] and [doc_values] are true")
            );
        }
        {
            Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
                minimalMapping(b);
                b.field("time_series_dimensions", List.of("key1", "key2", "field3.key3")).field("index", false).field("doc_values", true);
            })));
            assertThat(
                e.getCause().getMessage(),
                containsString("Field [time_series_dimensions] requires that [index] and [doc_values] are true")
            );
        }
    }

    public void testDimensionMultiValuedFieldTSDB() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimensions", List.of("key1", "key2", "field3.key3"));
        }), IndexMode.TIME_SERIES);

        ParsedDocument doc = mapper.parse(source(null, b -> {
            b.array("field.key1", "value1", "value2");
            b.field("@timestamp", Instant.now());
        }, TimeSeriesRoutingHashFieldMapper.encode(randomInt())));
        assertThat(doc.docs().get(0).getFields("field"), hasSize(greaterThan(1)));
    }

    public void testDimensionMultiValuedFieldNonTSDB() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimensions", List.of("key1", "key2", "field3.key3"));
        }), randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB));

        ParsedDocument doc = mapper.parse(source(b -> {
            b.array("field.key1", "value1", "value2");
            b.field("@timestamp", Instant.now());
        }));
        assertThat(doc.docs().get(0).getFields("field"), hasSize(greaterThan(1)));
    }

    @Override
    public void testNotIndexed() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.field("index", false);
        }));
        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").field("key", "value").endObject()));

        // No root fields: index=false and no root doc values on new indices.
        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(0, fields.size());

        List<IndexableField> keyedFields = parsedDoc.rootDoc().getFields("field._keyed");
        assertEquals(1, keyedFields.size());
        assertEquals(DocValuesType.SORTED_SET, keyedFields.get(0).fieldType().docValuesType());
    }

    public void testDisableIndexBinary() throws Exception {
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), true).build(),
            fieldMapping(b -> {
                b.field("type", "flattened");
                b.field("index", false);
            })
        ).documentMapper();
        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").field("key", "value").endObject()));

        // No root fields: index=false and no root doc values on new indices.
        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(0, fields.size());

        List<IndexableField> keyedFields = parsedDoc.rootDoc().getFields("field._keyed");
        assertEquals(1, keyedFields.size());
        assertEquals(DocValuesType.BINARY, keyedFields.get(0).fieldType().docValuesType());
    }

    public void testDisableIndexWithStoreRootDocValuesSetting() throws Exception {
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(IndexSettings.STORE_FLATTENED_ROOT_DOC_VALUES.getKey(), true).build(),
            fieldMapping(b -> {
                b.field("type", "flattened");
                b.field("index", false);
            })
        ).documentMapper();
        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").field("key", "value").endObject()));

        // Has root field: index=false, but store_root_doc_values=true
        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertEquals(DocValuesType.SORTED_SET, fields.get(0).fieldType().docValuesType());

        List<IndexableField> keyedFields = parsedDoc.rootDoc().getFields("field._keyed");
        assertEquals(1, keyedFields.size());
        assertEquals(DocValuesType.SORTED_SET, keyedFields.get(0).fieldType().docValuesType());
    }

    public void testDisableIndexWithStoreRootDocValuesSettingBinary() throws Exception {
        DocumentMapper mapper = createMapperService(
            Settings.builder()
                .put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), true)
                .put(IndexSettings.STORE_FLATTENED_ROOT_DOC_VALUES.getKey(), true)
                .build(),
            fieldMapping(b -> {
                b.field("type", "flattened");
                b.field("index", false);
            })
        ).documentMapper();
        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").field("key", "value").endObject()));

        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertEquals(DocValuesType.BINARY, fields.get(0).fieldType().docValuesType());

        List<IndexableField> keyedFields = parsedDoc.rootDoc().getFields("field._keyed");
        assertEquals(1, keyedFields.size());
        assertEquals(DocValuesType.BINARY, keyedFields.get(0).fieldType().docValuesType());
    }

    @Override
    public void testDisableDefaultIndex() throws IOException {
        var settings = Settings.builder().put(IndexSettings.INDEX_DISABLED_BY_DEFAULT.getKey(), true).build();
        var mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "flattened")));
        var documentMapper = mapperService.documentMapper();
        ParsedDocument doc = documentMapper.parse(source(b -> b.startObject("field").field("key", "value").endObject()));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(0, fields.size());
        List<IndexableField> keyedFields = doc.rootDoc().getFields("field._keyed");
        assertEquals(1, keyedFields.size());
        assertEquals(DocValuesType.SORTED_SET, keyedFields.get(0).fieldType().docValuesType());
    }

    public void testDisableDocValues() throws Exception {

        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.field("doc_values", false);
        }));
        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").field("key", "value").endObject()));

        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertEquals(DocValuesType.NONE, fields.get(0).fieldType().docValuesType());

        List<IndexableField> keyedFields = parsedDoc.rootDoc().getFields("field._keyed");
        assertEquals(1, keyedFields.size());
        assertEquals(DocValuesType.NONE, keyedFields.get(0).fieldType().docValuesType());

        List<IndexableField> fieldNamesFields = parsedDoc.rootDoc().getFields(FieldNamesFieldMapper.NAME);
        assertEquals(1, fieldNamesFields.size());
        assertEquals("field", fieldNamesFields.get(0).stringValue());
    }

    public void testIndexOptions() throws IOException {

        createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.field("index_options", "freqs");
        }));

        for (String indexOptions : Arrays.asList("positions", "offsets")) {
            Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
                b.field("type", "flattened");
                b.field("index_options", indexOptions);
            })));
            assertThat(
                e.getMessage(),
                containsString("Unknown value [" + indexOptions + "] for field [index_options] - accepted values are [docs, freqs]")
            );
        }
    }

    public void testNullField() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        ParsedDocument parsedDoc = mapper.parse(source(b -> b.nullField("field")));
        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(0, fields.size());
    }

    public void testBlankFieldName() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").field("", "value").endObject()));
        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
    }

    public void testDotOnlyFieldName() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        ParsedDocument parsedDoc = mapper.parse(
            source(b -> b.startObject("field").field(".", "value1").field("..", "value2").field("...", "value3").endObject())
        );
        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(6, fields.size());
    }

    public void testMixOfOrdinaryAndFlattenedFields() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            topMapping(
                b -> b.field("dynamic", "strict")
                    .startObject("properties")
                    .startObject("field")
                    .field("type", "flattened")
                    .endObject()
                    .startObject("a")
                    .field("type", "object")
                    .startObject("properties")
                    .startObject("b")
                    .field("type", "object")
                    .startObject("properties")
                    .startObject("c")
                    .field("type", "keyword")
                    .endObject()
                    .endObject()
                    .endObject()
                    .endObject()
                    .endObject()
                    .startObject("d")
                    .field("type", "object")
                    .startObject("properties")
                    .startObject("e")
                    .field("type", "keyword")
                    .endObject()
                    .endObject()
                    .endObject()
                    .endObject()
            )
        );
        ParsedDocument parsedDoc = mapper.parse(
            source(
                b -> b.startObject("field")
                    .field("", "value")
                    .field("subfield1", "value1")
                    .field("subfield2", "value2")
                    .endObject()
                    .startObject("a")
                    .startObject("b")
                    .field("c", "value3")
                    .endObject()
                    .endObject()
                    .field("d.e", "value4")
            )
        );
        assertNull(parsedDoc.dynamicMappingsUpdate());
        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(6, fields.size());
        fields = parsedDoc.rootDoc().getFields("a.b");
        assertEquals(0, fields.size());
        fields = parsedDoc.rootDoc().getFields("a.b.c");
        assertEquals(1, fields.size());
        fields = parsedDoc.rootDoc().getFields("d");
        assertEquals(0, fields.size());
        fields = parsedDoc.rootDoc().getFields("d.e");
        assertEquals(1, fields.size());
    }

    public void testMalformedJson() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> b.field("field", "not a JSON object"))));

        BytesReference doc2 = new BytesArray("{ \"field\": { \"key\": \"value\" ");
        expectThrows(DocumentParsingException.class, () -> mapper.parse(new SourceToParse("1", doc2, XContentType.JSON)));
    }

    public void testFieldMultiplicity() throws Exception {

        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        ParsedDocument parsedDoc = mapper.parse(source(b -> {
            b.startArray("field");
            {
                b.startObject().field("key1", "value").endObject();
                b.startObject();
                {
                    b.field("key2", true);
                    b.field("key3", false);
                }
                b.endObject();
            }
            b.endArray();
        }));

        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(6, fields.size());
        assertEquals(new BytesRef("value"), fields.get(0).binaryValue());
        assertEquals(new BytesRef("true"), fields.get(2).binaryValue());
        assertEquals(new BytesRef("false"), fields.get(4).binaryValue());

        List<IndexableField> keyedFields = parsedDoc.rootDoc().getFields("field._keyed");
        assertEquals(6, keyedFields.size());
        assertEquals(new BytesRef("key1\0value"), keyedFields.get(0).binaryValue());
        assertEquals(new BytesRef("key2\0true"), keyedFields.get(2).binaryValue());
        assertEquals(new BytesRef("key3\0false"), keyedFields.get(4).binaryValue());
    }

    public void testDepthLimit() throws IOException {
        // First verify the default behavior when depth_limit is not set.
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));

        mapperService.documentMapper().parse(source(b -> {
            b.startObject("field");
            {
                b.startObject("key1");
                {
                    b.startObject("key2").field("key3", "value").endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));

        // Set a lower value for depth_limit and check that the field is rejected.
        merge(mapperService, fieldMapping(b -> {
            b.field("type", "flattened");
            b.field("depth_limit", 2);
        }));

        expectThrows(DocumentParsingException.class, () -> mapperService.documentMapper().parse(source(b -> {
            b.startObject("field");
            {
                b.startObject("key1");
                {
                    b.startObject("key2").field("key3", "value").endObject();
                }
                b.endObject();
            }
            b.endObject();
        })));
    }

    public void testAllDimensionsInRoutingPath() throws IOException {
        MapperService mapper = createMapperService(
            fieldMapping(b -> b.field("type", "flattened").field("time_series_dimensions", List.of("key1", "subfield.key2")))
        );
        IndexSettings settings = createIndexSettings(
            IndexVersion.current(),
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), "time_series")
                .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), List.of("field.key1", "field.subfield.key2"))
                .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2021-04-28T00:00:00Z")
                .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2021-04-29T00:00:00Z")
                .build()
        );
        mapper.documentMapper().validate(settings, false);  // Doesn't throw
    }

    public void testSomeDimensionsInRoutingPath() throws IOException {
        MapperService mapper = createMapperService(
            fieldMapping(
                b -> b.field("type", "flattened").field("time_series_dimensions", List.of("key1", "subfield.key2", "key3", "subfield.key4"))
            )
        );
        IndexSettings settings = createIndexSettings(
            IndexVersion.current(),
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), "time_series")
                .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), List.of("field.key1", "field.subfield.key2"))
                .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2021-04-28T00:00:00Z")
                .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2021-04-29T00:00:00Z")
                .build()
        );
        mapper.documentMapper().validate(settings, false);  // Doesn't throw
    }

    public void testMissingDimensionInRoutingPath() throws IOException {
        MapperService mapper = createMapperService(
            fieldMapping(b -> b.field("type", "flattened").field("time_series_dimensions", List.of("key1", "subfield.key2")))
        );
        IndexSettings settings = createIndexSettings(
            IndexVersion.current(),
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), "time_series")
                .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), List.of("field.key1", "field.subfield.key2", "field.key3"))
                .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2021-04-28T00:00:00Z")
                .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2021-04-29T00:00:00Z")
                .build()
        );
        Exception ex = expectThrows(IllegalArgumentException.class, () -> mapper.documentMapper().validate(settings, false));
        assertEquals(
            "All fields that match routing_path must be configured with [time_series_dimension: true] "
                + "or flattened fields with a list of dimensions in [time_series_dimensions] and "
                + "without the [script] parameter. [field._keyed] was not a dimension.",
            ex.getMessage()
        );
    }

    public void testRoutingPathWithKeywordsAndFlattenedFields() throws IOException {
        DocumentMapper documentMapper = createDocumentMapper(mapping(b -> {
            b.startObject("flattened_field")
                .field("type", "flattened")
                .field("time_series_dimensions", List.of("key1", "key2"))
                .endObject();
            b.startObject("keyword_field");
            {
                b.field("type", "keyword");
                b.field("time_series_dimension", "true");
            }
            b.endObject();
        }));
        IndexSettings settings = createIndexSettings(
            IndexVersion.current(),
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), "time_series")
                .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), List.of("flattened_field.key1", "keyword_field"))
                .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2021-04-28T00:00:00Z")
                .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2021-04-29T00:00:00Z")
                .build()
        );
        documentMapper.validate(settings, false);
    }

    public void testEagerGlobalOrdinals() throws IOException {

        DocumentMapper defMapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        FieldMapper fieldMapper = (FieldMapper) defMapper.mappers().getMapper("field");
        assertFalse(fieldMapper.fieldType().eagerGlobalOrdinals());

        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.field("eager_global_ordinals", true);
        }));

        fieldMapper = (FieldMapper) mapper.mappers().getMapper("field");
        assertTrue(fieldMapper.fieldType().eagerGlobalOrdinals());
    }

    public void testPreserveLeafArraysParameter() throws IOException {
        for (var value : FlattenedFieldMapper.PreserveLeafArrays.values()) {
            DocumentMapper documentMapper = createDocumentMapper(fieldMapping(b -> {
                minimalMapping(b);
                b.field("preserve_leaf_arrays", value.toString());
            }));
            var mapper = (FlattenedFieldMapper) documentMapper.mappers().getMapper("field");
            assertThat(mapper.preserveLeafArrays(), equalTo(value));
        }

        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("preserve_leaf_arrays", "bogus");
        })));
        assertThat(
            e.getMessage(),
            equalTo("Failed to parse mapping: Unknown value [bogus] for field [preserve_leaf_arrays] - accepted values are [lossy, exact]")
        );
    }

    public void testPreserveLeafArraysParameterDefaultValue() throws IOException {
        {
            DocumentMapper documentMapper = createMapperService(fieldMapping(this::minimalMapping)).documentMapper();
            var mapper = (FlattenedFieldMapper) documentMapper.mappers().getMapper("field");
            assertThat(mapper.preserveLeafArrays(), equalTo(FlattenedFieldMapper.PreserveLeafArrays.LOSSY));
        }

        {
            DocumentMapper documentMapper = createMapperService(
                Settings.builder().put(SourceFieldMapper.SYNTHETIC_SOURCE_KEEP_INDEX_SETTING.getKey(), "none").build(),
                fieldMapping(this::minimalMapping)
            ).documentMapper();
            var mapper = (FlattenedFieldMapper) documentMapper.mappers().getMapper("field");
            assertThat(mapper.preserveLeafArrays(), equalTo(FlattenedFieldMapper.PreserveLeafArrays.LOSSY));
        }

        {
            DocumentMapper documentMapper = createMapperService(
                Settings.builder().put(SourceFieldMapper.SYNTHETIC_SOURCE_KEEP_INDEX_SETTING.getKey(), "arrays").build(),
                fieldMapping(this::minimalMapping)
            ).documentMapper();
            var mapper = (FlattenedFieldMapper) documentMapper.mappers().getMapper("field");
            assertThat(mapper.preserveLeafArrays(), equalTo(FlattenedFieldMapper.PreserveLeafArrays.EXACT));
        }

        for (var mode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            DocumentMapper documentMapper = createMapperService(
                Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).build(),
                fieldMapping(this::minimalMapping)
            ).documentMapper();
            var mapper = (FlattenedFieldMapper) documentMapper.mappers().getMapper("field");
            assertThat(
                "preserve_leaf_arrays should default to exact in strict columnar mode [" + mode + "]",
                mapper.preserveLeafArrays(),
                equalTo(FlattenedFieldMapper.PreserveLeafArrays.EXACT)
            );
        }
    }

    public void testIgnoreAbove() throws IOException {
        // First verify the default behavior when ignore_above is not set.
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        DocumentMapper mapper = mapperService.documentMapper();

        ParsedDocument parsedDoc = mapper.parse(source(b -> {
            b.startArray("field");
            {
                b.startObject().field("key", "a longer then usual value").endObject();
            }
            b.endArray();
        }));
        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(2, fields.size());

        // Set a lower value for ignore_above and check that the field is skipped.
        DocumentMapper newMapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.field("ignore_above", 10);
        }));

        parsedDoc = newMapper.parse(source(b -> {
            b.startArray("field");
            {
                b.startObject().field("key", "a longer then usual value").endObject();
            }
            b.endArray();
        }));
        List<IndexableField> newFields = parsedDoc.rootDoc().getFields("field");
        assertEquals(0, newFields.size());

        // using a key bigger than ignore_above should not prevent the field from being indexed, although we store key:value pairs
        parsedDoc = newMapper.parse(source(b -> {
            b.startArray("field");
            {
                b.startObject().field("key_longer_than_10chars", "value").endObject();
            }
            b.endArray();
        }));
        newFields = parsedDoc.rootDoc().getFields("field");
        assertEquals(2, newFields.size());
    }

    /**
     * using a key:value pair above the Lucene term length limit would throw an error on indexing
     * that we pre-empt with a nices exception
     */
    public void testOverLimitSizeKeyedValueException() throws IOException {
        DocumentMapper newMapper = createDocumentMapper(fieldMapping(b -> { b.field("type", "flattened"); }));

        String longKey = "x".repeat(32800);
        DocumentParsingException ex = expectThrows(DocumentParsingException.class, () -> newMapper.parse(source(b -> {
            b.startArray("field");
            {
                b.startObject().field(longKey, "value").endObject();
            }
            b.endArray();
        })));
        assertEquals(
            "Flattened field [field] contains a field whose keyed encoding is longer "
                + "than the allowed max length of 32766 bytes. Key length: "
                + longKey.length()
                + ", value length: 5 for key starting with [xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx]",
            ex.getCause().getMessage()
        );

        String value = "x".repeat(32800);
        ex = expectThrows(DocumentParsingException.class, () -> newMapper.parse(source(b -> {
            b.startArray("field");
            {
                b.startObject().field("key", value).endObject();
            }
            b.endArray();
        })));
        assertEquals(
            "Flattened field [field] contains a field whose keyed encoding is longer "
                + "than the allowed max length of 32766 bytes. Key length: 3, value length: "
                + value.length()
                + " for key starting with [key]",
            ex.getCause().getMessage()
        );
    }

    /**
     * A non-indexed flattened field in strictly columnar mode writes only binary doc values, which Lucene does not limit in
     * length, so a keyed value longer than {@link IndexWriter#MAX_TERM_LENGTH} is accepted and round-trips.
     */
    public void testKeyedValueLongerThan32766NotIndexedInColumnarModeIsAccepted() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "flattened").field("index", false)));
        String value = "x".repeat(IndexWriter.MAX_TERM_LENGTH + 100);
        assertEquals("{\"field\":{\"key\":\"" + value + "\"}}", syntheticSource(mapper, b -> b.field("field", Map.of("key", value))));
    }

    /**
     * An indexed flattened field in strictly columnar mode writes a keyed term only for a non-null leaf. An index created before
     * {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG} records a null leaf as a slot in the keyed binary doc values under the same
     * Lucene field name, and a document whose leaves are all null must still be accepted by Lucene next to documents with values, in
     * either order, add no keyed postings, and keep its null for synthetic source. A newer index drops the null, so that document is
     * simply empty.
     */
    public void testIndexedNullOnlyObjectInColumnarMode() throws IOException {
        for (IndexVersion version : List.of(IndexVersion.current(), legacyColumnarVersion())) {
            MapperService mapperService = createMapperService(
                version,
                Settings.builder()
                    .put(IndexSettings.MODE.getKey(), randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR).getName())
                    .build(),
                fieldMapping(b -> b.field("type", "flattened").field("index", true))
            );
            String key = randomAlphaOfLengthBetween(1, 5);
            String value = randomAlphanumericOfLength(5);
            assertNullOnlyDocumentIndexes(
                mapperService,
                "field" + FlattenedFieldMapper.KEYED_FIELD_SUFFIX,
                key,
                value,
                b -> b.startObject("field").field(key, value).endObject(),
                b -> b.startObject("field").nullField(key).endObject()
            );
        }
    }

    /**
     * The {@code _unmapped} sink writes through the same parser as a flattened field, and is indexed when the index does not disable
     * indexing by default, so an unmapped null on its own must index next to an unmapped value too.
     */
    public void testIndexedUnmappedSinkNullOnlyDocumentInColumnarMode() throws IOException {
        assumeTrue("requires the unmapped sink", FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled());
        for (IndexVersion version : List.of(IndexVersion.current(), legacyColumnarVersion())) {
            MapperService mapperService = createMapperService(
                version,
                Settings.builder()
                    .put(IndexSettings.MODE.getKey(), randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR).getName())
                    .put(IndexSettings.INDEX_DISABLED_BY_DEFAULT.getKey(), false)
                    .build(),
                topMapping(b -> b.field("dynamic", "flattened"))
            );
            String key = randomAlphaOfLengthBetween(1, 5);
            String value = randomAlphanumericOfLength(5);
            assertNullOnlyDocumentIndexes(
                mapperService,
                FlattenedFieldMapper.UNMAPPED_SINK_NAME + FlattenedFieldMapper.KEYED_FIELD_SUFFIX,
                key,
                value,
                b -> b.field(key, value),
                b -> b.nullField(key)
            );
        }
    }

    /** The newest index version that still records the null leaves of a flattened field. */
    private static IndexVersion legacyColumnarVersion() {
        return IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG);
    }

    /**
     * Indexes a document holding {@code key: value} and one holding only {@code key: null}, in both orders, and checks that Lucene
     * accepts both, that only the document with the value has a posting under {@code keyedField}, and that synthetic source gives the
     * null-only document back as it was sent, or without the null when the index drops it. Both documents get a {@code @timestamp} if
     * the index mode requires one.
     */
    private void assertNullOnlyDocumentIndexes(
        MapperService mapperService,
        String keyedField,
        String key,
        String value,
        CheckedConsumer<XContentBuilder, IOException> withValue,
        CheckedConsumer<XContentBuilder, IOException> nullOnly
    ) throws IOException {
        // Added only where required: elsewhere it would be one more field in the document, or a value in the _unmapped sink.
        String timestamp = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(randomMillisUpToYear9999());
        CheckedConsumer<XContentBuilder, IOException> withTimestamp = b -> {
            if (mapperService.mappingLookup().isDataStreamTimestampFieldEnabled()) {
                b.field(DataStreamTimestampFieldMapper.DEFAULT_PATH, timestamp);
            }
        };
        CheckedConsumer<XContentBuilder, IOException> valuedSource = withTimestamp.andThen(withValue);
        CheckedConsumer<XContentBuilder, IOException> nullOnlySource = withTimestamp.andThen(nullOnly);
        for (boolean nullOnlyFirst : new boolean[] { true, false }) {
            LuceneDocument valued = mapperService.documentMapper().parse(source(valuedSource)).rootDoc();
            LuceneDocument valueless = mapperService.documentMapper().parse(source(nullOnlySource)).rootDoc();
            withLuceneIndex(mapperService, iw -> {
                iw.addDocument(nullOnlyFirst ? valueless : valued);
                iw.addDocument(nullOnlyFirst ? valued : valueless);
            }, reader -> {
                assertEquals("null-only first: " + nullOnlyFirst, 2, reader.numDocs());
                Term keyedTerm = new Term(keyedField, FlattenedFieldParser.createKeyedValue(key, value));
                assertEquals("null-only first: " + nullOnlyFirst, 1, newSearcher(reader).count(new TermQuery(keyedTerm)));
                assertEquals("null-only first: " + nullOnlyFirst, 1, MultiTerms.getTerms(reader, keyedField).getDocCount());
            });
        }
        assertEquals(
            ColumnarNullPolicy.dropsNulls(mapperService.getIndexSettings())
                ? syntheticSource(mapperService.documentMapper(), withTimestamp)
                : source(nullOnlySource).source().originalBytes().utf8ToString(),
            syntheticSource(mapperService.documentMapper(), nullOnlySource)
        );
    }

    public void testKeyedValueLongerThan32766IndexedInColumnarModeIsRejected() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "flattened").field("index", true)));
        String value = "x".repeat(IndexWriter.MAX_TERM_LENGTH + 100);
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("field", Map.of("key", value))))
        );
        assertThat(e.getCause().getMessage(), containsString("allowed max length of " + IndexWriter.MAX_TERM_LENGTH + " bytes"));
    }

    /**
     * A non-indexed flattened field that does not use the time series doc values format writes sorted-set doc values, which
     * Lucene limits to {@link IndexWriter#MAX_TERM_LENGTH}, so it keeps that limit rather than the binary doc values limit.
     */
    public void testKeyedValueLongerThan32766NotIndexedSortedSetIsRejected() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), false).build();
        DocumentMapper mapper = createMapperService(settings, fieldMapping(b -> b.field("type", "flattened").field("index", false)))
            .documentMapper();
        String value = "x".repeat(IndexWriter.MAX_TERM_LENGTH + 100);
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("field", Map.of("key", value))))
        );
        assertThat(e.getCause().getMessage(), containsString("allowed max length of " + IndexWriter.MAX_TERM_LENGTH + " bytes"));
    }

    /**
     * Logsdb uses binary doc values for flattened fields, but the non-indexed field limit applies only in columnar index modes, so
     * a non-indexed flattened field keeps Lucene's term limit. Logsdb defaults {@code ignore_above} to 8191, which would drop the
     * value before the limit is checked, so it is raised here.
     */
    public void testKeyedValueLongerThan32766NotIndexedInLogsdbModeIsRejected() throws IOException {
        DocumentMapper mapper = createLogsModeDocumentMapper(
            fieldMapping(b -> b.field("type", "flattened").field("index", false).field("ignore_above", Integer.MAX_VALUE))
        );
        String value = "x".repeat(IndexWriter.MAX_TERM_LENGTH + 100);
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("@timestamp", "2026-01-01T00:00:00Z").field("field", Map.of("key", value))))
        );
        assertThat(e.getCause().getMessage(), containsString("allowed max length of " + IndexWriter.MAX_TERM_LENGTH + " bytes"));
    }

    public void testKeyedValueLongerThanNonIndexedFieldLimitIsRejected() throws IOException {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(IndexSettings.NON_INDEXED_FIELD_MAX_VALUE_LENGTH_SETTING.getKey(), "64kb")
            .build();
        DocumentMapper mapper = createMapperService(settings, fieldMapping(b -> b.field("type", "flattened").field("index", false)))
            .documentMapper();
        // The keyed encoding "key\0" + value adds 4 bytes to the value.
        String valueAtLimit = "x".repeat(64 * 1024 - 4);
        mapper.parse(source(b -> b.field("field", Map.of("key", valueAtLimit))));

        String valueOverLimit = valueAtLimit + "x";
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("field", Map.of("key", valueOverLimit))))
        );
        assertThat(e.getCause().getMessage(), containsString("allowed max length of 65536 bytes"));
    }

    public void testNullValues() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("field").field("type", "flattened").endObject();
            b.startObject("other_field");
            {
                b.field("type", "flattened");
                b.field("null_value", "placeholder");
            }
            b.endObject();
        }));

        ParsedDocument parsedDoc = mapper.parse(source(b -> {
            b.startObject("field").nullField("key").endObject();
            b.startObject("other_field").nullField("key").endObject();
        }));

        List<IndexableField> fields = parsedDoc.rootDoc().getFields("field");
        assertEquals(0, fields.size());

        List<IndexableField> otherFields = parsedDoc.rootDoc().getFields("other_field");
        assertEquals(2, otherFields.size());
        assertEquals(new BytesRef("placeholder"), otherFields.get(0).binaryValue());
        assertEquals(new BytesRef("placeholder"), otherFields.get(1).binaryValue());

        List<IndexableField> prefixedOtherFields = parsedDoc.rootDoc().getFields("other_field._keyed");
        assertEquals(2, prefixedOtherFields.size());
        assertEquals(new BytesRef("key\0placeholder"), prefixedOtherFields.get(0).binaryValue());
        assertEquals(new BytesRef("key\0placeholder"), prefixedOtherFields.get(1).binaryValue());
    }

    public void testSplitQueriesOnWhitespace() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.field("split_queries_on_whitespace", true);
        }));

        RootFlattenedFieldType rootFieldType = (RootFlattenedFieldType) mapperService.fieldType("field");
        assertThat(rootFieldType.getTextSearchInfo().searchAnalyzer().name(), equalTo("_whitespace"));
        assertTokenStreamContents(
            rootFieldType.getTextSearchInfo().searchAnalyzer().analyzer().tokenStream("", "Hello World"),
            new String[] { "Hello", "World" }
        );

        KeyedFlattenedFieldType keyedFieldType = (KeyedFlattenedFieldType) mapperService.fieldType("field.key");
        assertThat(keyedFieldType.getTextSearchInfo().searchAnalyzer().name(), equalTo("_whitespace"));
        assertTokenStreamContents(
            keyedFieldType.getTextSearchInfo().searchAnalyzer().analyzer().tokenStream("", "Hello World"),
            new String[] { "Hello", "World" }
        );
    }

    @Override
    protected Object generateRandomInputValue(MappedFieldType ft) {
        assumeFalse("Test implemented in a follow up", true);
        return null;
    }

    public void testDynamicTemplateAndDottedPaths() throws IOException {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            b.startObject();
            b.startObject("no_deep_objects");
            b.field("path_match", "*.*.*");
            b.field("match_mapping_type", "object");
            b.startObject("mapping");
            b.field("type", "flattened");
            b.endObject();
            b.endObject();
            b.endObject();
            b.endArray();
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.field("a.b.c.d", "value")));
        List<IndexableField> fields = doc.rootDoc().getFields("a.b.c");
        assertEquals(new BytesRef("value"), fields.get(0).binaryValue());
        List<IndexableField> keyed = doc.rootDoc().getFields("a.b.c._keyed");
        assertEquals(new BytesRef("d\0value"), keyed.get(0).binaryValue());
    }

    public void testAggregationsDocValuesDisabled() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("doc_values", false);
        }));
        assertAggregatableConsistency(mapperService.fieldType("field"));
    }

    public void testPropertiesKeywordSubfield() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDoc = mapper.parse(
            source(b -> b.startObject("field").field("host.name", "my-host").field("other", "val").endObject())
        );

        // Only the unmapped key "other" should appear in the flattened root/keyed fields.
        // The mapped key "host.name" is excluded from the flattened representation.
        List<IndexableField> rootFields = parsedDoc.rootDoc().getFields("field");
        assertEquals(2, rootFields.size());
        assertEquals(new BytesRef("val"), rootFields.get(0).binaryValue());

        List<IndexableField> keyedFields = parsedDoc.rootDoc().getFields("field._keyed");
        assertEquals(2, keyedFields.size());
        assertEquals(new BytesRef("other\0val"), keyedFields.get(0).binaryValue());

        // The mapped sub-field should produce its own typed field
        List<IndexableField> subFields = parsedDoc.rootDoc().getFields("field.host.name");
        assertThat(subFields.size(), equalTo(1));
        assertEquals(new BytesRef("my-host"), subFields.get(0).binaryValue());

        // The unmapped key should NOT produce a sub-field
        List<IndexableField> unmappedSubFields = parsedDoc.rootDoc().getFields("field.other");
        assertEquals(0, unmappedSubFields.size());
    }

    /**
     * The {@code field_extract} block-loader fuse must not fire for an explicitly mapped sub-key: the
     * keyed channel never stores mapped sub-fields, so a fused keyed load would return null while the
     * per-row evaluator over the merged root returns the value. The flattened root therefore advertises
     * {@code ExtractFlattenedSubfieldConfig} as supported only for unmapped (keyed) sub-keys, keeping
     * {@code field_extract}'s result the same regardless of which path the optimizer picks.
     */
    public void testSupportsBlockLoaderConfigExcludesMappedSubfield() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
            }
            b.endObject();
        }));
        RootFlattenedFieldType ft = (RootFlattenedFieldType) mapperService.fieldType("field");

        assertTrue("the declared sub-field must be recognised as mapped", ft.isMappedSubField("host.name"));
        assertFalse("an unmapped keyed sub-key must not be recognised as mapped", ft.isMappedSubField("other"));

        assertFalse(
            "the fuse must be refused for a mapped sub-key so field_extract falls back to the evaluator",
            ft.supportsBlockLoaderConfig(new ExtractFlattenedSubfieldConfig("host.name"), MappedFieldType.FieldExtractPreference.NONE)
        );
        assertTrue(
            "the fuse stays available for an unmapped keyed sub-key",
            ft.supportsBlockLoaderConfig(new ExtractFlattenedSubfieldConfig("other"), MappedFieldType.FieldExtractPreference.NONE)
        );
    }

    public void testPropertiesNestedObjectNotation() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        // Use nested object notation instead of a flat dotted key
        ParsedDocument parsedDoc = mapper.parse(source(b -> {
            b.startObject("field");
            {
                b.startObject("host").field("name", "my-host").endObject();
                b.field("other", "val");
            }
            b.endObject();
        }));

        // The mapped key "host.name" should still be excluded from root/keyed fields
        List<IndexableField> rootFields = parsedDoc.rootDoc().getFields("field");
        assertEquals(2, rootFields.size());
        assertEquals(new BytesRef("val"), rootFields.get(0).binaryValue());

        List<IndexableField> keyedFields = parsedDoc.rootDoc().getFields("field._keyed");
        assertEquals(2, keyedFields.size());
        assertEquals(new BytesRef("other\0val"), keyedFields.get(0).binaryValue());

        // The mapped sub-field should still be indexed through its own mapper
        List<IndexableField> subFields = parsedDoc.rootDoc().getFields("field.host.name");
        assertThat(subFields.size(), equalTo(1));
        assertEquals(new BytesRef("my-host"), subFields.get(0).binaryValue());
    }

    public void testPropertiesMultipleTypes() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
                b.startObject("host.ip").field("type", "ip").endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDoc = mapper.parse(
            source(b -> b.startObject("field").field("host.name", "my-host").field("host.ip", "192.168.1.1").endObject())
        );

        List<IndexableField> nameFields = parsedDoc.rootDoc().getFields("field.host.name");
        assertFalse("Expected keyword sub-field to produce fields", nameFields.isEmpty());

        List<IndexableField> ipFields = parsedDoc.rootDoc().getFields("field.host.ip");
        assertFalse("Expected ip sub-field to produce fields", ipFields.isEmpty());
    }

    public void testPropertiesFieldTypeResolution() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        // The mapped property should resolve to a keyword field type
        MappedFieldType hostNameType = mapperService.fieldType("field.host.name");
        assertNotNull(hostNameType);
        assertEquals("keyword", hostNameType.typeName());

        // An unmapped key should still resolve to a flattened keyed type
        MappedFieldType unmappedType = mapperService.fieldType("field.unmapped_key");
        assertNotNull(unmappedType);
        assertEquals("flattened", unmappedType.typeName());
    }

    public void testPropertiesSerialization() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
                b.startObject("service.name").field("type", "keyword").field("doc_values", false).endObject();
            }
            b.endObject();
        }));

        // Verify roundtrip: parse the serialized mapping and verify it produces the same output
        MapperService reparsedService = createMapperService(mapper.mappingSource().string());
        assertEquals(mapper.mappingSource(), reparsedService.documentMapper().mappingSource());
    }

    public void testPropertiesMerge() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        // Add a new property
        merge(mapperService, fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
                b.startObject("service.name").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        MappedFieldType hostNameType = mapperService.fieldType("field.host.name");
        assertNotNull(hostNameType);
        assertEquals("keyword", hostNameType.typeName());

        MappedFieldType serviceNameType = mapperService.fieldType("field.service.name");
        assertNotNull(serviceNameType);
        assertEquals("keyword", serviceNameType.typeName());
    }

    public void testPropertiesMergeTypeConflict() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        // Attempt to change the type of an existing property
        Exception e = expectThrows(IllegalArgumentException.class, () -> merge(mapperService, fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "ip").endObject();
            }
            b.endObject();
        })));
        assertThat(e.getMessage(), containsString("cannot be changed from type"));
    }

    public void testPropertiesDisallowedTypes() {
        for (String type : List.of("object", "nested", "flattened", "alias", "join", "completion", "geo_point")) {
            MapperParsingException e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
                b.field("type", "flattened");
                b.startObject("properties");
                if (type.equals("alias")) {
                    b.startObject("sub").field("type", "alias").field("path", "some_field").endObject();
                } else {
                    b.startObject("sub").field("type", type).endObject();
                }
                b.endObject();
            })));
            assertThat(
                "Type [" + type + "] should be disallowed",
                e.getMessage(),
                containsString("not supported as a mapped sub-field of flattened")
            );
        }
    }

    public void testPropertiesNoTypeSpecified() {
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            b.startObject("sub").field("doc_values", false).endObject();
            b.endObject();
        })));
        assertThat(e.getMessage(), containsString("No type specified for property [sub]"));
    }

    public void testPropertiesExpectedMap() {
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            b.field("sub", "not_a_map");
            b.endObject();
        })));
        assertThat(e.getMessage(), containsString("Expected map for property [sub]"));
    }

    public void testPropertiesCopyToDisallowed() {
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            b.startObject("status").field("type", "keyword").field("copy_to", "target_field").endObject();
            b.endObject();
        })));
        assertThat(e.getMessage(), containsString("[copy_to] is not supported on properties of flattened field"));
    }

    public void testPropertiesMultiFieldsDisallowed() {
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            b.startObject("status");
            {
                b.field("type", "keyword");
                b.startObject("fields");
                b.startObject("raw").field("type", "keyword").endObject();
                b.endObject();
            }
            b.endObject();
            b.endObject();
        })));
        assertThat(e.getMessage(), containsString("[fields] (multi-fields) is not supported on properties of flattened field"));
    }

    public void testPropertiesSubFieldMappingError() {
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            b.startObject("status").field("type", "keyword").field("not_a_real_param", true).endObject();
            b.endObject();
        })));
        assertThat(e.getMessage(), containsString("unknown parameter [not_a_real_param] on mapper [status]"));
    }

    public void testFlattenedAsMultiFieldIsAccepted() throws Exception {
        createDocumentMapper(mapping(b -> {
            b.startObject("my_field");
            {
                b.field("type", "keyword");
                b.startObject("fields");
                b.startObject("flat").field("type", "flattened").endObject();
                b.endObject();
            }
            b.endObject();
        }));
    }

    public void testPropertiesTotalFieldsCount() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("a").field("type", "keyword").endObject();
                b.startObject("b").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        FlattenedFieldMapper flattenedMapper = (FlattenedFieldMapper) mapper.mappers().getMapper("field");
        // 1 (flattened) + 2 (keyword properties)
        assertEquals(3, flattenedMapper.getTotalFieldsCount());
    }

    public void testPropertiesMultiValueArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("tags").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDoc = mapper.parse(
            source(b -> b.startObject("field").array("tags", "web", "prod", "us-east").field("other", "val").endObject())
        );

        List<IndexableField> tagFields = parsedDoc.rootDoc().getFields("field.tags");
        assertEquals(3, tagFields.size());
        Set<String> tagValues = new HashSet<>();
        for (IndexableField f : tagFields) {
            tagValues.add(f.binaryValue().utf8ToString());
        }
        assertEquals(Set.of("web", "prod", "us-east"), tagValues);

        List<IndexableField> rootFields = parsedDoc.rootDoc().getFields("field");
        assertEquals(2, rootFields.size());
    }

    public void testPropertiesNullValueForwarded() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("status").field("type", "keyword").field("null_value", "N/A").endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").nullField("status").field("other", "val").endObject()));

        List<IndexableField> statusFields = parsedDoc.rootDoc().getFields("field.status");
        assertThat(statusFields.size(), greaterThan(0));
        boolean foundNullValue = false;
        for (IndexableField f : statusFields) {
            if (f.binaryValue() != null && f.binaryValue().utf8ToString().equals("N/A")) {
                foundNullValue = true;
                break;
            }
        }
        assertTrue("Sub-field null_value should produce N/A", foundNullValue);
    }

    public void testPropertiesNullValueNotForwardedWithoutConfig() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("status").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").nullField("status").field("other", "val").endObject()));

        List<IndexableField> statusFields = parsedDoc.rootDoc().getFields("field.status");
        assertEquals(0, statusFields.size());
    }

    public void testPropertiesPreservedOnMergeWhenOmitted() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
                b.startObject("host.ip").field("type", "ip").endObject();
            }
            b.endObject();
        }));

        merge(mapperService, fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        assertNotNull(mapperService.fieldType("field.host.name"));
        assertEquals("keyword", mapperService.fieldType("field.host.name").typeName());
        assertNotNull(mapperService.fieldType("field.host.ip"));
        assertEquals("ip", mapperService.fieldType("field.host.ip").typeName());
    }

    public void testPropertiesAdditionalTypes() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("is_active").field("type", "boolean").endObject();
                b.startObject("score").field("type", "double").endObject();
                b.startObject("weight").field("type", "float").endObject();
                b.startObject("count").field("type", "integer").endObject();
                b.startObject("created").field("type", "date").endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDoc = mapper.parse(source(b -> {
            b.startObject("field");
            {
                b.field("is_active", true);
                b.field("score", 9.5);
                b.field("weight", 1.5f);
                b.field("count", 42);
                b.field("created", "2024-01-15");
                b.field("unmapped", "val");
            }
            b.endObject();
        }));

        assertThat(parsedDoc.rootDoc().getFields("field.is_active").size(), greaterThan(0));
        assertThat(parsedDoc.rootDoc().getFields("field.score").size(), greaterThan(0));
        assertThat(parsedDoc.rootDoc().getFields("field.weight").size(), greaterThan(0));
        assertThat(parsedDoc.rootDoc().getFields("field.count").size(), greaterThan(0));
        assertThat(parsedDoc.rootDoc().getFields("field.created").size(), greaterThan(0));

        List<IndexableField> rootFields = parsedDoc.rootDoc().getFields("field");
        assertEquals(2, rootFields.size());
        assertEquals(new BytesRef("val"), rootFields.get(0).binaryValue());
    }

    public void testPropertiesIgnoreAboveDoesNotAffectMappedProperty() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.field("ignore_above", 3);
            b.startObject("properties");
            {
                b.startObject("status").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDoc = mapper.parse(
            source(b -> b.startObject("field").field("status", "healthy").field("other", "long_value").endObject())
        );

        List<IndexableField> statusFields = parsedDoc.rootDoc().getFields("field.status");
        assertThat("ignore_above on flattened should not affect mapped property", statusFields.size(), greaterThan(0));
        assertEquals(new BytesRef("healthy"), statusFields.get(0).binaryValue());

        List<IndexableField> rootFields = parsedDoc.rootDoc().getFields("field");
        assertEquals("long_value exceeds ignore_above=3, should be skipped from root fields", 0, rootFields.size());
    }

    public void testPropertiesDepthLimitDoesNotAffectTopLevelMappedProperty() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.field("depth_limit", 1);
            b.startObject("properties");
            {
                b.startObject("status").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").field("status", "ok").endObject()));

        List<IndexableField> statusFields = parsedDoc.rootDoc().getFields("field.status");
        assertThat(statusFields.size(), greaterThan(0));
    }

    public void testPropertiesEmptyStringValue() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("name").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDoc = mapper.parse(source(b -> b.startObject("field").field("name", "").field("other", "val").endObject()));

        List<IndexableField> nameFields = parsedDoc.rootDoc().getFields("field.name");
        assertThat(nameFields.size(), greaterThan(0));
        assertEquals(new BytesRef(""), nameFields.get(0).binaryValue());
    }

    public void testPropertiesWithDocValuesOnly() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("sortfield").field("type", "keyword").field("index", false).endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDoc = mapper.parse(
            source(b -> b.startObject("field").field("sortfield", "value1").field("other", "value2").endObject())
        );

        List<IndexableField> subFields = parsedDoc.rootDoc().getFields("field.sortfield");
        assertEquals(1, subFields.size());
        assertEquals(DocValuesType.SORTED_SET, subFields.get(0).fieldType().docValuesType());
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        return new FlattenedFieldSyntheticSourceSupport();
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        throw new AssumptionViolatedException("not supported");
    }

    private static void randomMapExample(
        final Map<String, Object> example,
        int depth,
        int maxDepth,
        FlattenedFieldMapper.PreserveLeafArrays preserveLeafArrays
    ) {
        for (int i = 0; i < randomIntBetween(2, 5); i++) {
            int j = depth >= maxDepth ? randomIntBetween(1, 2) : randomIntBetween(1, 3);
            switch (j) {
                case 1 -> example.put(randomAlphaOfLength(10), randomAlphaOfLengthBetween(1, 10));
                case 2 -> {
                    int size = randomIntBetween(2, 10);
                    final Collection<String> stringSet = switch (preserveLeafArrays) {
                        case LOSSY -> new HashSet<>();
                        case EXACT -> new ArrayList<>();
                    };

                    while (stringSet.size() < size) {
                        stringSet.add(String.valueOf(randomIntBetween(10_000, 2_000_000)));
                    }
                    final List<String> randomList = new ArrayList<>(stringSet);
                    if (preserveLeafArrays == FlattenedFieldMapper.PreserveLeafArrays.LOSSY) {
                        Collections.sort(randomList);
                    }
                    example.put(randomAlphaOfLength(6), randomList);
                }
                case 3 -> {
                    final Map<String, Object> nested = new HashMap<>();
                    randomMapExample(nested, depth + 1, maxDepth, preserveLeafArrays);
                    example.put(randomAlphaOfLength(10), nested);
                }
                default -> throw new IllegalArgumentException("value: [" + j + "] unexpected");
            }
        }
    }

    private static class FlattenedFieldSyntheticSourceSupport implements SyntheticSourceSupport {
        private final Integer ignoreAbove = randomBoolean() ? randomIntBetween(4, 10) : null;
        private final FlattenedFieldMapper.PreserveLeafArrays preserveLeafArrays = randomFrom(
            FlattenedFieldMapper.PreserveLeafArrays.values()
        );

        @Override
        public SyntheticSourceExample example(int maxValues) throws IOException {
            if (randomBoolean()) {
                // Create a singleton value
                var value = randomObject();
                return new SyntheticSourceExample(value, mergeIntoExpectedMap(List.of(value)), this::mapping);
            }

            // Create an array of flattened field values
            var values = new ArrayList<Map<String, Object>>();
            for (int i = 0; i < maxValues; i++) {
                values.add(randomObject());
            }
            var merged = mergeIntoExpectedMap(values);

            return new SyntheticSourceExample(values, merged, this::mapping);
        }

        private Map<String, Object> randomObject() {
            var maxDepth = randomIntBetween(1, 3);

            final Map<String, Object> map = new HashMap<>();
            randomMapExample(map, 0, maxDepth, preserveLeafArrays);

            return map;
        }

        // Since arrays are moved to leafs in synthetic source, the result is not an array of objects
        // but one big object containing merged values from all input objects.
        // This function performs that transformation.
        private Map<String, Object> mergeIntoExpectedMap(List<Map<String, Object>> inputValues) {
            // Fields are sorted since they come (mostly) from doc_values.
            var result = new TreeMap<String, Object>();
            doMerge(inputValues, result);
            return result;
        }

        @SuppressWarnings("unchecked")
        private void doMerge(List<Map<String, Object>> inputValues, TreeMap<String, Object> result) {
            for (var iv : inputValues) {
                for (var field : iv.entrySet()) {
                    if (field.getValue() instanceof Map<?, ?> inputNestedMap) {
                        var intermediateResultMap = result.get(field.getKey());
                        if (intermediateResultMap == null) {
                            var map = new TreeMap<String, Object>();

                            result.put(field.getKey(), map);
                            doMerge(List.of((Map<String, Object>) inputNestedMap), map);
                        } else if (intermediateResultMap instanceof Map<?, ?> m) {
                            doMerge(List.of((Map<String, Object>) inputNestedMap), (TreeMap<String, Object>) m);
                        } else {
                            throw new IllegalStateException("Conflicting entries in merged map");
                        }
                    } else {
                        var valueAtCurrentLevel = result.get(field.getKey());
                        if (valueAtCurrentLevel == null) {
                            result.put(field.getKey(), field.getValue());
                        } else if (valueAtCurrentLevel instanceof List) {
                            ((List<Object>) valueAtCurrentLevel).add(field.getValue());
                        } else {
                            var list = new ArrayList<>();
                            list.add(valueAtCurrentLevel);
                            list.add(field.getValue());

                            result.put(field.getKey(), list);
                        }
                    }
                }
            }
        }

        @Override
        public List<SyntheticSourceInvalidExample> invalidExample() throws IOException {
            return List.of();
        }

        private void mapping(XContentBuilder b) throws IOException {
            b.field("type", "flattened");
            if (ignoreAbove != null) {
                b.field("ignore_above", ignoreAbove);
            }
            b.field("preserve_leaf_arrays", preserveLeafArrays.toString());
        }
    }

    public void testSyntheticSourceWithOnlyIgnoredValues() throws IOException {
        // given
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name()).build();
        DocumentMapper mapper = createMapperService(
            IndexVersions.STORE_IGNORED_FLATTENED_FIELDS_IN_BINARY_DOC_VALUES,
            settings,
            mapping(b -> {
                b.startObject("field").field("type", "flattened").field("ignore_above", 1).endObject();
            })
        ).documentMapper();

        // when
        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.field("key1", "val1");
                b.startObject("obj1");
                {
                    b.field("key2", "val2");
                    b.field("key3", List.of("val3", "val4"));
                }
                b.endObject();
            }
            b.endObject();
            b.field("@timestamp", "2025-01-01T00:00:00Z");
        });

        // then
        assertThat(syntheticSource, equalTo("""
            {"@timestamp":"2025-01-01T00:00:00.000Z","field":{"key1":"val1","obj1":{"key2":"val2","key3":["val3","val4"]}}}"""));
    }

    public void testSyntheticSourceWithOnlyIgnoredValuesStoredFields() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field").field("type", "flattened").field("ignore_above", 1).endObject();
        })).documentMapper();

        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.field("key1", "val1");
                b.startObject("obj1");
                {
                    b.field("key2", "val2");
                    b.field("key3", List.of("val3", "val4"));
                }
                b.endObject();
            }
            b.endObject();
        });
        assertThat(syntheticSource, equalTo("{\"field\":{\"key1\":\"val1\",\"obj1\":{\"key2\":\"val2\",\"key3\":[\"val3\",\"val4\"]}}}"));
    }

    public void testSyntheticSourceWithCommonLeafField() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(
            mapping(b -> { b.startObject("field").field("type", "flattened").endObject(); })
        ).documentMapper();

        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.startObject("obj1").field("key", "foo").endObject();
                b.startObject("obj2").field("key", "bar").endObject();
            }
            b.endObject();
        });
        assertThat(syntheticSource, equalTo("""
            {"field":{"obj1":{"key":"foo"},"obj2":{"key":"bar"}}}"""));
    }

    public void testSyntheticSourceWithScalarObjectMismatch() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(
            mapping(b -> { b.startObject("field").field("type", "flattened").endObject(); })
        ).documentMapper();

        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.field("key1.key2", "foo");
                b.startObject("key1");
                {
                    b.startObject("key2").field("key3", "bar").endObject();
                    b.field("key4", "baz");
                }
                b.endObject();
                b.field("key5", "qux");
            }
            b.endObject();
        });
        assertThat(syntheticSource, equalTo("""
            {"field":{"key1":{"key2":"foo","key2.key3":"bar","key4":"baz"},"key5":"qux"}}"""));
    }

    public void testSyntheticSourceWithScalarObjectMismatchArray() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(
            mapping(b -> { b.startObject("field").field("type", "flattened").endObject(); })
        ).documentMapper();

        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.array("key1.key2", "qux", "foo");
                b.startObject("key1");
                {
                    b.field("key2.key3", "baz");
                    b.field("key2", "bar");
                }
                b.endObject();
            }
            b.endObject();
        });
        assertThat(syntheticSource, equalTo("""
            {"field":{"key1":{"key2":["bar","foo","qux"],"key2.key3":"baz"}}}"""));
    }

    public void testSyntheticSourceWithEmptyObject() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(
            mapping(b -> { b.startObject("field").field("type", "flattened").endObject(); })
        ).documentMapper();

        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.field("key1", "foo");
                b.startObject("key2").endObject();
            }
            b.endObject();
        });
        // Objects without any values are not included in the synthetic source
        assertThat(syntheticSource, equalTo("""
            {"field":{"key1":"foo"}}"""));
    }

    public void testSyntheticSourceWithMatchesInNestedPath() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(
            mapping(b -> { b.startObject("field").field("type", "flattened").endObject(); })
        ).documentMapper();

        // This test covers a scenario that previously had a bug.
        // Since a.b.c and b.b.d have a matching middle key `b`, and b.b.d starts with a `b`,
        // startObject was not called for the first `b` in b.b.d.
        // For a full explanation see this comment: https://github.com/elastic/elasticsearch/pull/129600#issuecomment-3024476134
        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.startObject("a");
                {
                    b.startObject("b").field("c", "1").endObject();
                }
                b.endObject();
                b.startObject("b");
                {
                    b.startObject("b").field("d", "2").endObject();
                }
                b.endObject();
            }
            b.endObject();
        });
        assertThat(syntheticSource, equalTo("""
            {"field":{"a":{"b":{"c":"1"}},"b":{"b":{"d":"2"}}}}"""));
    }

    public void testPreserveLeafArraysExactSingleValue() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field").field("type", "flattened").field("preserve_leaf_arrays", "exact").endObject();
        })).documentMapper();

        CheckedConsumer<XContentBuilder, IOException> example = b -> b.startObject("field")
            .field("leaf", "foo")
            .array("leaf2", "bar")
            .endObject();

        assertThat(syntheticSource(mapper, example), equalTo("{\"field\":{\"leaf\":\"foo\",\"leaf2\":\"bar\"}}"));
    }

    public void testPreserveLeafArraysExactWithObjectArrays() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field").field("type", "flattened").field("preserve_leaf_arrays", "exact").endObject();
        })).documentMapper();

        CheckedConsumer<XContentBuilder, IOException> example = b -> {
            b.startObject("field");
            b.startArray("sub1");
            b.startObject();
            b.field("sub2", "foo");
            b.endObject();
            b.startObject();
            b.field("sub2", "bar");
            b.endObject();
            b.startObject();
            b.array("sub2", "baz", "bat");
            b.endObject();
            b.endArray();
            b.endObject();
        };

        assertThat(syntheticSource(mapper, example), equalTo("{\"field\":{\"sub1\":{\"sub2\":[\"foo\",\"bar\",\"baz\",\"bat\"]}}}"));
    }

    /**
     * With {@code preserve_leaf_arrays: exact}, array-order offsets for a key are encoded relative to the
     * values seen by a single {@code parseCreateField} call. When the flattened field's top-level value is an
     * array of objects (field multiplicity), {@code parseCreateField} runs once per array element, each time
     * with a fresh offsets-tracking context, while the keyed values across all elements are merged into one
     * document-wide sorted-unique set. The offsets from one element are then decoded against a value set they
     * were never computed against, silently dropping values from other elements. See
     * <a href="https://github.com/elastic/elasticsearch/issues/153014">#153014</a>.
     */
    public void testPreserveLeafArraysExactWithFieldMultiplicity() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field").field("type", "flattened").field("preserve_leaf_arrays", "exact").endObject();
        })).documentMapper();

        CheckedConsumer<XContentBuilder, IOException> example = b -> {
            b.startArray("field");
            {
                b.startObject();
                b.array("key", "b", "a");
                b.endObject();
                b.startObject();
                b.field("key", "c");
                b.endObject();
            }
            b.endArray();
        };

        assertThat(syntheticSource(mapper, example), equalTo("{\"field\":{\"key\":[\"b\",\"a\",\"c\"]}}"));
    }

    public void testPreserveLeafArraysExactWithAllNulls() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field").field("type", "flattened").field("preserve_leaf_arrays", "exact").endObject();
        })).documentMapper();

        CheckedConsumer<XContentBuilder, IOException> example = b -> b.startObject("field")
            .nullField("leaf")
            .array("leaf2", null, null)
            .endObject();

        assertThat(syntheticSource(mapper, example), equalTo("{\"field\":{\"leaf\":null,\"leaf2\":[null,null]}}"));
    }

    private static void flattenedPreserveLeafArrayExample(XContentBuilder b) throws IOException {
        b.startObject("field");
        {
            b.startArray("leaf_key");
            b.value("zebra");
            b.value("apple");
            b.nullValue();
            b.value("moon");
            b.value("apple");
            b.nullValue();
            b.value("banana");
            b.endArray();
        }
        b.endObject();
    }

    public void testSyntheticSourceSortedSetDocValuesWithPreserveLeafArraysLossy() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field").field("type", "flattened").field("preserve_leaf_arrays", "lossy").endObject();
        })).documentMapper();

        assertThat(syntheticSource(mapper, FlattenedFieldMapperTests::flattenedPreserveLeafArrayExample), equalTo("""
            {"field":{"leaf_key":["apple","banana","moon","zebra"]}}"""));
    }

    public void testSyntheticSourceBinaryDocValuesWithPreserveLeafArraysLossy() throws IOException {
        Settings settings = Settings.builder()
            .put("index.mapping.source.mode", "synthetic")
            .put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), true)
            .build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("field").field("type", "flattened").field("preserve_leaf_arrays", "lossy").endObject();
        })).documentMapper();

        assertThat(syntheticSource(mapper, FlattenedFieldMapperTests::flattenedPreserveLeafArrayExample), equalTo("""
            {"field":{"leaf_key":["apple","banana","moon","zebra"]}}"""));
    }

    public void testSyntheticSourceSortedSetDocValuesWithPreserveLeafArraysExact() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field").field("type", "flattened").field("preserve_leaf_arrays", "exact").endObject();
        })).documentMapper();

        assertThat(syntheticSource(mapper, FlattenedFieldMapperTests::flattenedPreserveLeafArrayExample), equalTo("""
            {"field":{"leaf_key":["zebra","apple",null,"moon","apple",null,"banana"]}}"""));
    }

    public void testSyntheticSourceBinaryDocValuesWithPreserveLeafArraysExact() throws IOException {
        Settings settings = Settings.builder()
            .put("index.mapping.source.mode", "synthetic")
            .put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), true)
            .build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("field").field("type", "flattened").field("preserve_leaf_arrays", "exact").endObject();
        })).documentMapper();

        assertThat(syntheticSource(mapper, FlattenedFieldMapperTests::flattenedPreserveLeafArrayExample), equalTo("""
            {"field":{"leaf_key":["zebra","apple",null,"moon","apple",null,"banana"]}}"""));
    }

    public void testMultipleDotsInPath() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(
            mapping(b -> { b.startObject("field").field("type", "flattened").endObject(); })
        ).documentMapper();

        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.startObject(".");
                {
                    b.field(".", "bar");
                }
                b.endObject();
            }
            b.endObject();
        });
        // This behavior is weird to say the least. But this is the only reasonable way to interpret the meaning of the path `...`
        assertThat(syntheticSource, equalTo("""
            {"field":{"":{"":{"":{"":"bar"}}}}}"""));
    }

    public void testSyntheticSourceWithMappedProperties() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "flattened");
                b.startObject("properties");
                {
                    b.startObject("host.name").field("type", "keyword").endObject();
                }
                b.endObject();
            }
            b.endObject();
        })).documentMapper();

        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.startObject("host").field("name", "server-a").endObject();
                b.field("unmapped_key", "some_value");
            }
            b.endObject();
        });
        assertThat(syntheticSource, equalTo("{\"field\":{\"unmapped_key\":\"some_value\",\"host.name\":\"server-a\"}}"));
    }

    public void testSyntheticSourceWithMappedPropertiesOnly() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "flattened");
                b.startObject("properties");
                {
                    b.startObject("status").field("type", "keyword").endObject();
                    b.startObject("code").field("type", "long").endObject();
                }
                b.endObject();
            }
            b.endObject();
        })).documentMapper();

        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.field("status", "ok");
                b.field("code", 200);
            }
            b.endObject();
        });
        assertThat(syntheticSource, equalTo("{\"field\":{\"code\":200,\"status\":\"ok\"}}"));
    }

    public void testSyntheticSourceMappedPropertyFieldOrdering() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "flattened");
                b.startObject("properties");
                {
                    b.startObject("c_mapped").field("type", "keyword").endObject();
                }
                b.endObject();
            }
            b.endObject();
        })).documentMapper();

        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.field("a_unmapped", "val_a");
                b.field("c_mapped", "val_c");
                b.field("e_unmapped", "val_e");
            }
            b.endObject();
        });
        // Mapped properties are written after unmapped keys in the current implementation
        assertThat(syntheticSource, equalTo("{\"field\":{\"a_unmapped\":\"val_a\",\"e_unmapped\":\"val_e\",\"c_mapped\":\"val_c\"}}"));
    }

    /**
     * Mapped sub-fields that keep their values in stored fields must load them whether or not the flattened root has its own
     * {@code ignore_above}, which decides if the root has an ignored-values stored field.
     */
    public void testSyntheticSourceMappedSubFieldStoredValues() throws IOException {
        boolean rootIgnoreAbove = randomBoolean();
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "flattened");
                if (rootIgnoreAbove) {
                    b.field("ignore_above", 100);
                }
                b.startObject("properties");
                {
                    b.startObject("name").field("type", "keyword").field("ignore_above", 3).endObject();
                    b.startObject("desc").field("type", "text").endObject();
                }
                b.endObject();
            }
            b.endObject();
        })).documentMapper();

        assertThat(
            syntheticSource(mapper, b -> b.startObject("field").field("name", "too_long").endObject()),
            equalTo("{\"field\":{\"name\":\"too_long\"}}")
        );
        assertThat(
            syntheticSource(mapper, b -> b.startObject("field").field("desc", "some text").endObject()),
            equalTo("{\"field\":{\"desc\":\"some text\"}}")
        );
    }

    private static final String TIMESTAMP = "2024-01-01T00:00:00.000Z";

    private MapperService createMappedSubFieldMapperService(IndexMode mode, String type) throws IOException {
        return createMappedSubFieldMapperService(IndexVersion.current(), mode, type);
    }

    private MapperService createMappedSubFieldMapperService(IndexVersion version, IndexMode mode, String type) throws IOException {
        return createMapperService(version, Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).build(), mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("labels").field("type", "flattened");
            b.startObject("properties").startObject("n").field("type", type).endObject().endObject();
            b.endObject();
        }));
    }

    /** Two distinct values of {@code type}, each written the way synthetic source writes it back. */
    private static List<Object> twoDistinctSubFieldValues(String type) {
        return switch (type) {
            case "keyword" -> {
                String first = randomAlphaOfLength(5);
                yield List.of(first, randomValueOtherThan(first, () -> randomAlphaOfLength(5)));
            }
            case "long" -> {
                long first = randomLong();
                yield List.of(first, randomValueOtherThan(first, ESTestCase::randomLong));
            }
            case "ip" -> {
                String first = NetworkAddress.format(randomIp(randomBoolean()));
                yield List.of(first, randomValueOtherThan(first, () -> NetworkAddress.format(randomIp(randomBoolean()))));
            }
            case "boolean" -> {
                boolean first = randomBoolean();
                yield List.of(first, first == false);
            }
            case "date" -> {
                long first = randomLongBetween(0, 4102444800000L);
                long second = randomValueOtherThan(first, () -> randomLongBetween(0, 4102444800000L));
                yield List.of(
                    DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(first),
                    DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(second)
                );
            }
            default -> throw new AssertionError(type);
        };
    }

    /** A random array of {@code values} and nulls, holding at least one null. */
    private static List<Object> randomArrayWithNull(List<Object> values) {
        List<Object> array = new ArrayList<>();
        int size = between(1, 5);
        for (int i = 0; i < size; i++) {
            array.add(randomBoolean() ? null : randomFrom(values));
        }
        array.set(between(0, size - 1), null);
        return array;
    }

    private void assertMappedSubFieldRoundTrips(DocumentMapper mapper, List<Object> array) throws IOException {
        assertMappedSubFieldSource(mapper, array, array);
    }

    /** Indexes {@code array} as the sub-field and asserts the synthetic source holds {@code expected} there, or nothing if it is null. */
    private void assertMappedSubFieldSource(DocumentMapper mapper, List<Object> array, Object expected) throws IOException {
        XContentBuilder expectedSource = XContentBuilder.builder(XContentType.JSON.xContent());
        expectedSource.startObject().field("@timestamp", TIMESTAMP);
        if (expected != null) {
            expectedSource.startObject("labels").field("n", expected).endObject();
        }
        expectedSource.endObject();
        String actual = syntheticSource(mapper, b -> b.field("@timestamp", TIMESTAMP).startObject("labels").field("n", array).endObject());
        assertThat(actual, equalTo(BytesReference.bytes(expectedSource).utf8ToString()));
    }

    /**
     * A mapped sub-field is parsed by its own mapper, so a strictly columnar index drops every null of its array, as it does for any
     * other field (see {@link ColumnarNullPolicy}): what is left is the array of the remaining values, a scalar for a single value, and
     * the sub-field being absent for none.
     */
    public void testMappedSubFieldDropsNullsInStrictColumnar() throws IOException {
        assumeTrue("behind a feature flag", ColumnarNullPolicy.FEATURE_FLAG.isEnabled());
        String type = randomFrom("keyword", "long", "ip", "boolean", "date");
        DocumentMapper mapper = createMappedSubFieldMapperService(IndexMode.LOGSDB_COLUMNAR, type).documentMapper();
        List<Object> array = randomArrayWithNull(twoDistinctSubFieldValues(type));
        List<Object> remaining = array.stream().filter(Objects::nonNull).toList();
        assertMappedSubFieldSource(mapper, array, remaining.isEmpty() ? null : remaining.size() == 1 ? remaining.get(0) : remaining);
        assertMappedSubFieldSource(mapper, Arrays.asList(null, null), null);
    }

    /**
     * A mapped sub-field tells an element of its own array from a bare value by the immediate parent the parser records, so the flattened
     * parser has to record its own arrays and objects. In a strictly columnar index created before
     * {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG} a null inside the sub-field's own array keeps its slot, while a bare null is the
     * sub-field being absent (see {@link ColumnarNullPolicy}).
     */
    public void testMappedSubFieldKeepsNullsInItsOwnArrayInLegacyStrictColumnar() throws IOException {
        String type = randomFrom("keyword", "long", "ip", "boolean", "date");
        DocumentMapper mapper = createMappedSubFieldMapperService(legacyColumnarVersion(), IndexMode.LOGSDB_COLUMNAR, type)
            .documentMapper();
        assertMappedSubFieldRoundTrips(mapper, randomArrayWithNull(twoDistinctSubFieldValues(type)));
        String absent = syntheticSource(mapper, b -> b.field("@timestamp", TIMESTAMP));
        assertThat(
            syntheticSource(mapper, b -> b.field("@timestamp", TIMESTAMP).startObject("labels").nullField("n").endObject()),
            equalTo(absent)
        );
    }

    /**
     * With {@code synthetic_source_keep: arrays}, the logsdb default, a mapped sub-field records offsets for its own array, so the array
     * comes back in its original order, with its duplicates and nulls.
     */
    public void testMappedSubFieldKeepsItsArrayInLogsdb() throws IOException {
        String type = randomFrom("keyword", "long", "ip", "boolean", "date");
        DocumentMapper mapper = createMappedSubFieldMapperService(IndexMode.LOGSDB, type).documentMapper();
        List<Object> values = twoDistinctSubFieldValues(type);
        assertMappedSubFieldRoundTrips(mapper, List.of(values.get(0), values.get(1), values.get(0)));
        assertMappedSubFieldRoundTrips(mapper, randomArrayWithNull(values));
    }

    public void testExistsQueryOnMappedProperty() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("host.name").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(
                mapperService.documentMapper()
                    .parse(source(b -> b.startObject("field").field("host.name", "server-a").field("other", "val").endObject()))
                    .rootDoc()
            );
            iw.addDocument(
                mapperService.documentMapper().parse(source(b -> b.startObject("field").field("other", "val2").endObject())).rootDoc()
            );
        }, reader -> {
            IndexSearcher searcher = newSearcher(reader);
            MappedFieldType hostNameType = mapperService.fieldType("field.host.name");
            Query existsQuery = hostNameType.existsQuery(null);
            assertEquals(1, searcher.count(existsQuery));
        });
    }

    public void testSyntheticSourceWithUnmappedKeysOnly() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "flattened");
                b.startObject("properties");
                {
                    b.startObject("host.name").field("type", "keyword").endObject();
                }
                b.endObject();
            }
            b.endObject();
        })).documentMapper();

        var syntheticSource = syntheticSource(mapper, b -> {
            b.startObject("field");
            {
                b.field("unmapped", "value");
            }
            b.endObject();
        });
        assertThat(syntheticSource, equalTo("{\"field\":{\"unmapped\":\"value\"}}"));
    }

    public void testKeyedFlattenedDocValuesBlockLoaderWithMappedProperties() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("status").field("type", "keyword").endObject();
                b.startObject("code").field("type", "long").endObject();
            }
            b.endObject();
        }));

        MappedFieldType.BlockLoaderContext blContext = mock(MappedFieldType.BlockLoaderContext.class);
        when(blContext.fieldExtractPreference()).thenReturn(MappedFieldType.FieldExtractPreference.DOC_VALUES);
        when(blContext.ordinalsByteSize()).thenReturn(ByteSizeValue.ofMb(1));

        MappedFieldType unmappedKeyType = mapperService.fieldType("field.unmapped_key");
        assertThat(unmappedKeyType, instanceOf(KeyedFlattenedFieldType.class));
        BlockLoader unmappedBlockLoader = unmappedKeyType.blockLoader(blContext);
        assertThat(unmappedBlockLoader, instanceOf(KeyedFlattenedDocValuesBlockLoader.class));

        MappedFieldType statusFieldType = mapperService.fieldType("field.status");
        assertEquals("keyword", statusFieldType.typeName());
        BlockLoader statusBlockLoader = statusFieldType.blockLoader(blContext);

        MappedFieldType codeFieldType = mapperService.fieldType("field.code");
        assertEquals("long", codeFieldType.typeName());
        BlockLoader codeBlockLoader = codeFieldType.blockLoader(blContext);

        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(
                mapperService.documentMapper()
                    .parse(
                        source(
                            b -> b.startObject("field")
                                .field("status", "ok")
                                .field("code", 200)
                                .field("unmapped_key", "some_value")
                                .endObject()
                        )
                    )
                    .rootDoc()
            );
            iw.addDocument(
                mapperService.documentMapper()
                    .parse(source(b -> b.startObject("field").field("status", "active").field("code", 201).endObject()))
                    .rootDoc()
            );
        }, reader -> {
            LeafReaderContext leaf = reader.leaves().get(0);

            BlockLoader.ColumnAtATimeReader unmappedReader = unmappedBlockLoader.columnAtATimeReader(leaf)
                .apply(newLimitedBreaker(ByteSizeValue.ofMb(1)));
            try {
                TestBlock block = (TestBlock) unmappedReader.read(TestBlock.factory(), TestBlock.docs(0, 1), 0, false);
                assertThat(block.size(), equalTo(2));
                assertThat(block.get(0), equalTo(new BytesRef("some_value")));
                assertNull("doc without the unmapped key should be null", block.get(1));
            } finally {
                unmappedReader.close();
            }

            BlockLoader.ColumnAtATimeReader statusReader = statusBlockLoader.columnAtATimeReader(leaf)
                .apply(newLimitedBreaker(ByteSizeValue.ofMb(1)));
            try {
                TestBlock block = (TestBlock) statusReader.read(TestBlock.factory(), TestBlock.docs(0, 1), 0, false);
                assertThat(block.size(), equalTo(2));
                assertThat(block.get(0), equalTo(new BytesRef("ok")));
                assertThat(block.get(1), equalTo(new BytesRef("active")));
            } finally {
                statusReader.close();
            }

            BlockLoader.ColumnAtATimeReader codeReader = codeBlockLoader.columnAtATimeReader(leaf)
                .apply(newLimitedBreaker(ByteSizeValue.ofMb(1)));
            try {
                TestBlock block = (TestBlock) codeReader.read(TestBlock.factory(), TestBlock.docs(0, 1), 0, false);
                assertThat(block.size(), equalTo(2));
                assertThat(block.get(0), equalTo(200L));
                assertThat(block.get(1), equalTo(201L));
            } finally {
                codeReader.close();
            }
        });
    }

    public void testBlockLoaderForMappedRootLoadsFromSource() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("properties");
            {
                b.startObject("status").field("type", "keyword").endObject();
                b.startObject("code").field("type", "long").endObject();
            }
            b.endObject();
        }));

        MappedFieldType fieldType = mapperService.fieldType("field");
        assertThat(fieldType, instanceOf(RootFlattenedFieldType.class));

        BlockLoader blockLoader = fieldType.blockLoader(new DummyBlockLoaderContext.MapperServiceBlockLoaderContext(mapperService) {
            @Override
            public MappedFieldType.FieldExtractPreference fieldExtractPreference() {
                return MappedFieldType.FieldExtractPreference.DOC_VALUES;
            }
        });
        assertThat(blockLoader, instanceOf(BlockSourceReader.BytesRefsBlockLoader.class));
    }

    @Override
    protected boolean supportsDynamicallyAddedMultiFields() {
        return false;
    }

    @Override
    protected boolean supportsCopyTo() {
        return false;
    }

    @Override
    public void assertStoredFieldsEquals(String info, IndexReader leftReader, IndexReader rightReader) throws IOException {
        assert leftReader.maxDoc() == rightReader.maxDoc();
        StoredFields leftStoredFields = leftReader.storedFields();
        StoredFields rightStoredFields = rightReader.storedFields();
        for (int i = 0; i < leftReader.maxDoc(); i++) {
            Document leftDoc = leftStoredFields.document(i);
            Document rightDoc = rightStoredFields.document(i);

            // Everything is from LuceneTestCase except this part.
            // LuceneTestCase sorts by name of the field only which results in a difference
            // between keyed ignored field values that have the same name.
            Comparator<IndexableField> comp = Comparator.comparing(IndexableField::name).thenComparing(IndexableField::binaryValue);
            List<IndexableField> leftFields = new ArrayList<>(leftDoc.getFields());
            List<IndexableField> rightFields = new ArrayList<>(rightDoc.getFields());
            Collections.sort(leftFields, comp);
            Collections.sort(rightFields, comp);

            Iterator<IndexableField> leftIterator = leftFields.iterator();
            Iterator<IndexableField> rightIterator = rightFields.iterator();
            while (leftIterator.hasNext()) {
                assertTrue(info, rightIterator.hasNext());
                assertStoredFieldEquals(info, leftIterator.next(), rightIterator.next());
            }
            assertFalse(info, rightIterator.hasNext());
        }
    }

    public void testPassthroughWithNegativePriorityThrows() throws IOException {
        Exception e = expectThrows(Exception.class, () -> createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("passthrough").field("priority", -1).endObject();
            b.startObject("properties").startObject("status").field("type", "keyword").endObject().endObject();
        })));
        assertThat(e.getMessage(), containsString("passthrough"));
    }

    public void testPassthroughWithoutPropertiesThrows() throws IOException {
        for (int priority : new int[] { 0, 5, 100 }) {
            final int p = priority;
            MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
                b.field("type", "flattened");
                b.startObject("passthrough").field("priority", p).endObject();
            })));
            assertThat(e.getMessage(), containsString("passthrough"));
            assertThat(e.getMessage(), containsString("properties"));
        }
    }

    public void testPassthroughMissingPriorityThrows() throws IOException {
        Exception e = expectThrows(Exception.class, () -> createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("passthrough").endObject();
            b.startObject("properties").startObject("status").field("type", "keyword").endObject().endObject();
        })));
        assertThat(e.getMessage(), containsString("priority"));
    }

    public void testPassthroughWithSubFields() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("passthrough").field("priority", 10).endObject();
            b.startObject("properties");
            b.startObject("status").field("type", "keyword").endObject();
            b.startObject("count").field("type", "long").endObject();
            b.endObject();
        }));
        FlattenedFieldMapper mapper = (FlattenedFieldMapper) mapperService.mappingLookup().getMapper("field");
        assertTrue(mapper.isPassthrough());
        assertEquals(10, mapper.priority());
        assertEquals(2, mapper.passThroughSubFields().size());
        // root-level aliases are registered
        assertNotNull(mapperService.fieldType("status"));
        assertNotNull(mapperService.fieldType("count"));
    }

    public void testNoPassthroughWhenParamAbsent() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "flattened")));
        FlattenedFieldMapper mapper = (FlattenedFieldMapper) mapperService.mappingLookup().getMapper("field");
        assertFalse(mapper.isPassthrough());
        assertNull(mapperService.fieldType("status"));
    }

    public void testPassthroughRootFieldWins() throws IOException {
        // root "status" is long; passthrough sub-field "status" is keyword — types differ so we can
        // confirm the root concrete field wins rather than the passthrough alias
        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("status").field("type", "long").endObject();
            b.startObject("labels");
            b.field("type", "flattened");
            b.startObject("passthrough").field("priority", 10).endObject();
            b.startObject("properties").startObject("status").field("type", "keyword").endObject().endObject();
            b.endObject();
        }));
        MappedFieldType ft = mapperService.fieldType("status");
        assertNotNull(ft);
        assertEquals("long", ft.typeName());
    }

    public void testPassthroughNotSerializedWhenAbsent() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "flattened")));
        String serialized = mapperService.documentMapper().mappingSource().toString();
        assertFalse(serialized.contains("passthrough"));
    }

    public void testPassthroughRoundTrip() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "flattened");
            b.startObject("passthrough").field("priority", 7).endObject();
            b.startObject("properties").startObject("status").field("type", "keyword").endObject().endObject();
        }));
        DocumentMapper mapper = mapperService.documentMapper();
        String serialized = mapper.mappingSource().toString();
        assertThat(serialized, containsString("\"passthrough\":{\"priority\":7}"));
        // re-parse to confirm round-trip
        MapperService reparsed = createMapperService(mapper.mappingSource().string());
        FlattenedFieldMapper reparsedMapper = (FlattenedFieldMapper) reparsed.mappingLookup().getMapper("field");
        assertTrue(reparsedMapper.isPassthrough());
        assertEquals(7, reparsedMapper.priority());
    }

    @Override
    protected List<SortShortcutSupport> getSortShortcutSupport() {
        return List.of(new SortShortcutSupport(this::minimalMapping, this::writeField, true));
    }

    @Override
    protected boolean supportsDocValuesSkippers() {
        return false;
    }

    public void testIgnoredFieldStoredInBinaryDocValuesForLogsDbIndex() throws IOException {
        // given
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name()).build();
        DocumentMapper mapper = createMapperService(
            IndexVersions.STORE_IGNORED_FLATTENED_FIELDS_IN_BINARY_DOC_VALUES,
            settings,
            fieldMapping(b -> b.field("type", "flattened").field("ignore_above", 5))
        ).documentMapper();

        // when
        ParsedDocument doc = mapper.parse(
            source(b -> b.startObject("field").field("key", "valuetoolong").endObject().field("@timestamp", "2025-01-01T00:00:00Z"))
        );

        // then
        assertFalse(
            doc.rootDoc().getFields("field._keyed._ignored").stream().anyMatch(f -> f instanceof org.apache.lucene.document.StoredField)
        );
        assertTrue(doc.rootDoc().getFields("field._keyed._ignored").stream().anyMatch(f -> f instanceof MultiValuedBinaryDocValuesField));
    }

    /**
     * Standard indices don't use TSDB's doc values format (useTimeSeriesDocValuesFormat), hence binary doc values should not be enabled.
     */
    public void testIgnoredFieldStoredInStoredFieldsForStandardIndex() throws IOException {
        // given
        Settings settings = Settings.builder().put("index.mapping.source.mode", "synthetic").build();
        DocumentMapper mapper = createMapperService(
            IndexVersions.STORE_IGNORED_FLATTENED_FIELDS_IN_BINARY_DOC_VALUES,
            settings,
            fieldMapping(b -> b.field("type", "flattened").field("ignore_above", 5))
        ).documentMapper();

        // when
        ParsedDocument doc = mapper.parse(source(b -> b.startObject("field").field("key", "valuetoolong").endObject()));

        // then
        assertTrue(
            doc.rootDoc().getFields("field._keyed._ignored").stream().anyMatch(f -> f instanceof org.apache.lucene.document.StoredField)
        );
        assertFalse(doc.rootDoc().getFields("field._keyed._ignored").stream().anyMatch(f -> f instanceof MultiValuedBinaryDocValuesField));
    }

    /**
     * Previous index version doesn't support using binary doc values for ignored fields, hence it must default to stored fields.
     */
    public void testIgnoredFieldStoredInStoredFieldsInPreviousIndexVersion() throws IOException {
        // given
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name()).build();
        DocumentMapper mapper = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.STORE_IGNORED_FLATTENED_FIELDS_IN_BINARY_DOC_VALUES),
            settings,
            fieldMapping(b -> b.field("type", "flattened").field("ignore_above", 5))
        ).documentMapper();

        // when
        ParsedDocument doc = mapper.parse(
            source(b -> b.startObject("field").field("key", "valuetoolong").endObject().field("@timestamp", "2025-01-01T00:00:00Z"))
        );

        // then
        assertTrue(
            doc.rootDoc().getFields("field._keyed._ignored").stream().anyMatch(f -> f instanceof org.apache.lucene.document.StoredField)
        );
        assertFalse(doc.rootDoc().getFields("field._keyed._ignored").stream().anyMatch(f -> f instanceof MultiValuedBinaryDocValuesField));
    }

    /**
     * Verifies that reusing a {@link FlattenedDocValuesSyntheticFieldLoader} across multiple leaf readers does not leak stale binary doc
     * values from a previous segment.
     */
    public void testDocValuesLoaderResetsBinaryDocValuesAcrossLeafReaders() throws IOException {
        // given: two documents — one with a flattened field, one without — in separate segments
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name()).build();
        DocumentMapper mapper = createMapperService(
            IndexVersions.STORE_IGNORED_FLATTENED_FIELDS_IN_BINARY_DOC_VALUES,
            settings,
            mapping(b -> b.startObject("field").field("type", "flattened").endObject())
        ).documentMapper();

        ParsedDocument docWithField = mapper.parse(
            source(b -> b.startObject("field").field("key", "value").endObject().field("@timestamp", "2025-01-01T00:00:00Z"))
        );
        docWithField.updateSeqID(0, 0);
        docWithField.version().setLongValue(0);

        ParsedDocument docWithoutField = mapper.parse(source(b -> b.field("@timestamp", "2025-01-02T00:00:00Z")));
        docWithoutField.updateSeqID(1, 1);
        docWithoutField.version().setLongValue(1);

        try (Directory directory = newDirectory()) {
            IndexWriterConfig config = new IndexWriterConfig();
            config.setMergePolicy(NoMergePolicy.INSTANCE);
            try (IndexWriter writer = new IndexWriter(directory, config)) {
                writer.addDocuments(docWithField.docs());
                writer.commit();
                writer.addDocuments(docWithoutField.docs());
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                List<LeafReaderContext> leaves = reader.leaves();
                assertThat(leaves, hasSize(2));

                // Create a single loader instance reused across segments, as RootFlattenedDocValuesBlockLoader does
                FlattenedDocValuesSyntheticFieldLoader loader = new FlattenedDocValuesSyntheticFieldLoader(
                    "field",
                    "field._keyed",
                    null,
                    "field",
                    true,
                    List.of(),
                    false,
                    FlattenedFieldMapper.PreserveLeafArrays.LOSSY,
                    false
                );

                // when: load from first segment which has the flattened field
                var dvLoader1 = loader.docValuesLoader(leaves.get(0).reader(), null);
                assertNotNull(dvLoader1);
                assertTrue(dvLoader1.advanceToDoc(0));
                assertTrue(loader.hasValue());

                // when: load from second segment which does NOT have the flattened field
                var dvLoader2 = loader.docValuesLoader(leaves.get(1).reader(), null);

                // then: the loader should report no values, not stale values from the first segment
                assertNull("docValuesLoader should return null when field has no doc values in segment", dvLoader2);
                assertFalse("stale binary doc values leaked from previous segment", loader.hasValue());
            }
        }
    }

    /**
     * Verifies that reusing a {@link FlattenedDocValuesSyntheticFieldLoader} across multiple leaf readers does not leak stale ignored
     * binary doc values from a previous segment.
     */
    public void testDocValuesLoaderResetsIgnoredDocValuesAcrossLeafReaders() throws IOException {
        // given: ignored values stored in binary doc values (LogsDB with ignore_above)
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name()).build();
        DocumentMapper mapper = createMapperService(
            IndexVersions.STORE_IGNORED_FLATTENED_FIELDS_IN_BINARY_DOC_VALUES,
            settings,
            mapping(b -> b.startObject("field").field("type", "flattened").field("ignore_above", 1).endObject())
        ).documentMapper();

        // All values exceed ignore_above=1, so they go to the ignored field
        ParsedDocument docWithIgnored = mapper.parse(
            source(b -> b.startObject("field").field("key", "value").endObject().field("@timestamp", "2025-01-01T00:00:00Z"))
        );
        docWithIgnored.updateSeqID(0, 0);
        docWithIgnored.version().setLongValue(0);

        ParsedDocument docWithoutField = mapper.parse(source(b -> b.field("@timestamp", "2025-01-02T00:00:00Z")));
        docWithoutField.updateSeqID(1, 1);
        docWithoutField.version().setLongValue(1);

        try (Directory directory = newDirectory()) {
            IndexWriterConfig config = new IndexWriterConfig();
            config.setMergePolicy(NoMergePolicy.INSTANCE);
            try (IndexWriter writer = new IndexWriter(directory, config)) {
                writer.addDocuments(docWithIgnored.docs());
                writer.commit();
                writer.addDocuments(docWithoutField.docs());
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                List<LeafReaderContext> leaves = reader.leaves();
                assertThat(leaves, hasSize(2));

                FlattenedDocValuesSyntheticFieldLoader loader = new FlattenedDocValuesSyntheticFieldLoader(
                    "field",
                    "field._keyed",
                    "field._keyed._ignored",
                    "field",
                    true,
                    List.of(),
                    true,
                    FlattenedFieldMapper.PreserveLeafArrays.LOSSY,
                    false
                );

                // when: load from first segment which has ignored values
                var dvLoader1 = loader.docValuesLoader(leaves.get(0).reader(), null);
                assertNotNull(dvLoader1);
                assertTrue(dvLoader1.advanceToDoc(0));
                assertTrue(loader.hasValue());

                // when: load from second segment which has no flattened field at all
                var dvLoader2 = loader.docValuesLoader(leaves.get(1).reader(), null);

                // then: the loader should report no values, not stale ignored values
                assertNull("docValuesLoader should return null when field has no doc values in segment", dvLoader2);
                assertFalse("stale ignored binary doc values leaked from previous segment", loader.hasValue());
            }
        }
    }

    public void testSyntheticFieldLoaderRejectsIgnoredBinaryDocValuesWithoutBinaryDocValues() {
        // storeIgnoredFieldsInBinaryDocValues=true requires usesBinaryDocValues=true
        AssertionError e = expectThrows(
            AssertionError.class,
            () -> new FlattenedDocValuesSyntheticFieldLoader(
                "field",
                "field._keyed",
                "field._keyed._ignored",
                "field",
                false,
                List.of(),
                true,
                FlattenedFieldMapper.PreserveLeafArrays.LOSSY,
                false
            )
        );
        assertThat(e.getMessage(), containsString("storeIgnoredFieldsInBinaryDocValues requires usesBinaryDocValues"));
    }

    private final Set<String> roundtripMaskedFields = Set.of(
        SourceFieldMapper.RECOVERY_SOURCE_NAME,
        SourceFieldMapper.RECOVERY_SOURCE_SIZE_NAME,
        "*.offsets"
    );

    @Override
    protected void validateRoundTripReader(String syntheticSource, DirectoryReader reader, DirectoryReader roundTripReader)
        throws IOException {
        assertReaderEquals(
            "round trip " + syntheticSource,
            new WildcardFieldMaskingReader(roundtripMaskedFields, reader),
            new WildcardFieldMaskingReader(roundtripMaskedFields, roundTripReader)
        );
    }

    @Override
    protected boolean supportsIndexSortRangeTest() {
        // NOTE: The values of a flattened field are objects, not the scalar sample values.
        return false;
    }
}
