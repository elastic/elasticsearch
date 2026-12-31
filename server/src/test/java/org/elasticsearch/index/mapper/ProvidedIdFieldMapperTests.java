/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.column.BinaryColumn;
import org.apache.lucene.document.column.Column;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.engine.IndexOperationBatch;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.MultiValueMode;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.sourcebatch.MappedColumns;
import org.elasticsearch.transport.BytesRefRecycler;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.function.BooleanSupplier;

import static org.elasticsearch.index.mapper.MapperService.MergeReason.MAPPING_RECOVERY;
import static org.elasticsearch.index.mapper.MapperService.MergeReason.MAPPING_UPDATE;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ProvidedIdFieldMapperTests extends MapperServiceTestCase {

    public void testIncludeInObjectNotAllowed() throws Exception {
        DocumentMapper docMapper = createDocumentMapper(mapping(b -> {}));

        Exception e = expectThrows(DocumentParsingException.class, () -> docMapper.parse(source(b -> b.field("_id", 1))));

        assertThat(e.getCause().getMessage(), containsString("Field [_id] is a metadata field and cannot be added inside a document"));
    }

    public void testDefaults() throws IOException {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {}));
        ParsedDocument document = mapper.parse(source(b -> {}));
        List<IndexableField> fields = document.rootDoc().getFields(IdFieldMapper.NAME);
        assertEquals(1, fields.size());
        assertEquals(IndexOptions.DOCS, fields.get(0).fieldType().indexOptions());
        assertTrue(fields.get(0).fieldType().stored());
        assertEquals(Uid.encodeId("1"), fields.get(0).binaryValue());
    }

    public void testEnableFieldData() throws IOException {
        boolean[] enabled = new boolean[1];
        BooleanSupplier idFieldDataEnabled = () -> enabled[0];

        MapperService mapperService = createMapperService(() -> enabled[0], mapping(b -> {}));
        ProvidedIdFieldMapper.IdFieldType ft = (ProvidedIdFieldMapper.IdFieldType) mapperService.fieldType("_id");

        IllegalArgumentException exc = expectThrows(
            IllegalArgumentException.class,
            () -> ft.fielddataBuilder(FieldDataContext.noRuntimeFields(idFieldDataEnabled, "index", "test")).build(null, null)
        );
        assertThat(exc.getMessage(), containsString(IndicesService.INDICES_ID_FIELD_DATA_ENABLED_SETTING.getKey()));
        assertFalse(ft.isAggregatable(idFieldDataEnabled));

        enabled[0] = true;
        ft.fielddataBuilder(FieldDataContext.noRuntimeFields(idFieldDataEnabled, "index", "test")).build(null, null);
        assertWarnings(ProvidedIdFieldMapper.ID_FIELD_DATA_DEPRECATION_MESSAGE);
        assertTrue(ft.isAggregatable(idFieldDataEnabled));
    }

    // Regular sorting on _id is supported, but bucketed sorting (e.g. top_metrics) is not and must be a 400, not a 500.
    public void testBucketedSortOnIdThrowsIllegalArgument() {
        var fieldData = ProvidedIdFieldMapper.COLUMNAR_ID.fieldType()
            .fielddataBuilder(FieldDataContext.noRuntimeFields("index", "test"))
            .build(null, null);
        assertNotNull(fieldData.sortField(null, MultiValueMode.MIN, null, false));
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> fieldData.newBucketedSort(null, null, MultiValueMode.MIN, null, SortOrder.ASC, DocValueFormat.RAW, 1, null)
        );
        assertThat(e.getMessage(), containsString("_id"));
    }

    public void testFetchIdFieldValue() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "keyword")));
        String id = randomAlphaOfLength(12);
        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(mapperService.documentMapper().parse(source(id, b -> b.field("field", "value"), null)).rootDoc());
        }, iw -> {
            SearchLookup lookup = new SearchLookup(
                mapperService::fieldType,
                fieldDataLookup(mapperService),
                SourceProvider.fromLookup(mapperService.mappingLookup(), null, mapperService.getMapperMetrics().sourceFieldMetrics(), null)
            );
            SearchExecutionContext searchExecutionContext = mock(SearchExecutionContext.class);
            when(searchExecutionContext.lookup()).thenReturn(lookup);
            ProvidedIdFieldMapper.IdFieldType ft = (ProvidedIdFieldMapper.IdFieldType) mapperService.fieldType("_id");
            ValueFetcher valueFetcher = ft.valueFetcher(searchExecutionContext, null);
            IndexSearcher searcher = newSearcher(iw);
            LeafReaderContext context = searcher.getIndexReader().leaves().get(0);
            Source source = lookup.getSource(context, 0);
            valueFetcher.setNextReader(context);
            assertEquals(List.of(id), valueFetcher.fetchValues(source, 0, new ArrayList<>()));
        });
    }

    public void testSourceDescription() throws IOException {
        String id = randomAlphaOfLength(4);
        assertThat(
            ProvidedIdFieldMapper.DOCUMENT_ID.documentDescription(
                new TestDocumentParserContext(MappingLookup.EMPTY, source(id, b -> {}, randomAlphaOfLength(2)))
            ),
            equalTo("document with id '" + id + "'")
        );
    }

    public void testParsedDescription() throws IOException {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {}));
        String id = randomAlphaOfLength(4);
        ParsedDocument document = mapper.parse(source(id, b -> {}, null));
        assertThat(ProvidedIdFieldMapper.DOCUMENT_ID.documentDescription(document), equalTo("[" + id + "]"));
    }

    public void testColumnarModeStoresBinaryDocValues() throws IOException {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.startObject("_id").field("mode", "columnar").endObject()));
        String id = randomAlphaOfLength(12);
        ParsedDocument document = mapper.parse(source(id, b -> {}, null));

        List<IndexableField> idFields = document.rootDoc().getFields(IdFieldMapper.NAME);
        assertEquals(1, idFields.size());
        IndexableField idField = idFields.get(0);
        assertEquals(IndexOptions.DOCS, idField.fieldType().indexOptions());
        assertEquals(DocValuesType.BINARY, idField.fieldType().docValuesType());
        assertFalse("_id should not be stored in columnar mode", idField.fieldType().stored());
        assertThat(idField, instanceOf(ProvidedIdFieldMapper.ColumnarIdField.class));
        assertEquals(Uid.encodeId(id), idField.binaryValue());
    }

    public void testColumnarModeMappingSerialization() throws IOException {
        // Columnar
        MapperService mapperService = createMapperService(topMapping(b -> b.startObject("_id").field("mode", "columnar").endObject()));
        String mapping = mapperService.documentMapper().mappingSource().string();
        assertThat(mapping, containsString("\"mode\":\"columnar\""));

        // Document
        mapperService = createMapperService(topMapping(b -> b.startObject("_id").field("mode", "document").endObject()));
        mapping = mapperService.documentMapper().mappingSource().string();
        // empty because document is the default:
        assertThat(mapping, containsString("{\"_doc\":{}"));

        // Document with columnar is the default:
        mapperService = createMapperService(
            Settings.builder().put("index.mapping.use_columnar_id_mode_by_default", true).build(),
            topMapping(b -> b.startObject("_id").field("mode", "document").endObject())
        );
        mapping = mapperService.documentMapper().mappingSource().string();
        assertThat(mapping, containsString("\"mode\":\"document\""));
    }

    public void testDocumentModeRejectedInStrictColumnarIndexMode() throws IOException {
        for (IndexMode indexMode : Arrays.stream(IndexMode.availableModes()).filter(IndexMode::isStrictColumnar).toList()) {
            Settings settings = Settings.builder().put("index.mode", indexMode.getName()).build();
            MapperParsingException e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(settings, topMapping(b -> b.startObject("_id").field("mode", "document").endObject()))
            );
            assertThat(e.getMessage(), containsString("_id does not support [mode=document]"));
            assertThat(e.getMessage(), containsString(indexMode.getName()));
        }
    }

    public void testColumnarModeAllowedInStrictColumnarIndexMode() throws IOException {
        for (IndexMode indexMode : Arrays.stream(IndexMode.availableModes()).filter(IndexMode::isStrictColumnar).toList()) {
            Settings settings = Settings.builder()
                .put("index.mode", indexMode.getName())
                .put(IndexSettings.USE_COLUMNAR_ID_BY_DEFAULT.getKey(), true)
                .build();
            MapperService mapperService = createMapperService(
                settings,
                topMapping(b -> b.startObject("_id").field("mode", "columnar").endObject())
            );
            ProvidedIdFieldMapper idMapper = mapperService.mappingLookup()
                .getMapping()
                .getMetadataMapperByClass(ProvidedIdFieldMapper.class);
            assertTrue("_id should be columnar in a strictly columnar index mode", idMapper.isColumnarMode());
        }
    }

    public void testDocumentModeAllowedInStandardIndexMode() throws IOException {
        // The strictly columnar gate must not over-reach: explicit document mode is still allowed in a standard index.
        MapperService mapperService = createMapperService(topMapping(b -> b.startObject("_id").field("mode", "document").endObject()));
        ProvidedIdFieldMapper idMapper = mapperService.mappingLookup().getMapping().getMetadataMapperByClass(ProvidedIdFieldMapper.class);
        assertFalse("_id should be document mode in a standard index mode", idMapper.isColumnarMode());
    }

    public void testDefaultModeNotSerialized() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {}));
        String mapping = mapperService.documentMapper().mappingSource().string();
        assertFalse("default mode should not be serialized", mapping.contains("\"mode\""));
    }

    public void testColumnarModeNotUpdateable() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {}));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(mapperService, topMapping(b -> b.startObject("_id").field("mode", "columnar").endObject()))
        );
        assertThat(e.getMessage(), containsString("Cannot update parameter [mode]"));
    }

    public void testBloomFilterMappingSerialization() throws IOException {
        for (boolean bloomFilter : new boolean[] { true, false }) {
            MapperService mapperService = createMapperService(
                topMapping(b -> b.startObject("_id").field("bloom_filter", bloomFilter).endObject())
            );
            String mapping = mapperService.documentMapper().mappingSource().string();
            assertThat(mapping, containsString("\"_id\":{\"bloom_filter\":" + bloomFilter + "}"));
            IdFieldMapper idMapper = mapperService.mappingLookup().getMapping().getMetadataMapperByClass(ProvidedIdFieldMapper.class);
            assertThat(idMapper.bloomFilter(), equalTo(bloomFilter));
            assertFalse(idMapper.isColumnarMode());
        }
    }

    public void testBloomFilterWithColumnarMode() throws IOException {
        MapperService mapperService = createMapperService(
            topMapping(b -> b.startObject("_id").field("mode", "columnar").field("bloom_filter", true).endObject())
        );
        String mapping = mapperService.documentMapper().mappingSource().string();
        assertThat(mapping, containsString("\"_id\":{\"mode\":\"columnar\",\"bloom_filter\":true}"));
        IdFieldMapper idMapper = mapperService.mappingLookup().getMapping().getMetadataMapperByClass(ProvidedIdFieldMapper.class);
        assertThat(idMapper.bloomFilter(), equalTo(true));
        assertTrue(idMapper.isColumnarMode());
    }

    public void testDefaultBloomFilterNotSerialized() throws IOException {
        MapperService mapperService = createMapperService(topMapping(b -> b.startObject("_id").field("mode", "columnar").endObject()));
        String mapping = mapperService.documentMapper().mappingSource().string();
        assertFalse("default bloom_filter should not be serialized", mapping.contains("bloom_filter"));
        IdFieldMapper idMapper = mapperService.mappingLookup().getMapping().getMetadataMapperByClass(ProvidedIdFieldMapper.class);
        assertNull(idMapper.bloomFilter());
    }

    public void testBloomFilterNotUpdateable() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {}));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(mapperService, topMapping(b -> b.startObject("_id").field("bloom_filter", true).endObject()))
        );
        assertThat(e.getMessage(), containsString("Cannot update parameter [bloom_filter] from [unset] to [true]"));
    }

    public void testBloomFilterCannotChangeOrBeRemoved() throws IOException {
        boolean bloomFilter = randomBoolean();
        MapperService mapperService = createMapperService(
            topMapping(b -> b.startObject("_id").field("bloom_filter", bloomFilter).endObject())
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(mapperService, topMapping(b -> b.startObject("_id").field("bloom_filter", bloomFilter == false).endObject()))
        );
        assertThat(
            e.getMessage(),
            containsString("Cannot update parameter [bloom_filter] from [" + bloomFilter + "] to [" + (bloomFilter == false) + "]")
        );
    }

    public void testUpdateThatOmitsBloomFilterKeepsIt() throws IOException {
        boolean bloomFilter = randomBoolean();
        MapperService mapperService = createMapperService(
            topMapping(b -> b.startObject("_id").field("mode", "columnar").field("bloom_filter", bloomFilter).endObject())
        );
        String expected = "\"_id\":{\"mode\":\"columnar\",\"bloom_filter\":" + bloomFilter + "}";

        merge(mapperService, topMapping(b -> b.startObject("_id").field("mode", "columnar").endObject()));
        assertThat(mapperService.documentMapper().mappingSource().string(), containsString(expected));

        merge(mapperService, mapping(b -> b.startObject("foo").field("type", "keyword").endObject()));
        assertThat(mapperService.documentMapper().mappingSource().string(), containsString(expected));
        IdFieldMapper idMapper = mapperService.mappingLookup().getMapping().getMetadataMapperByClass(ProvidedIdFieldMapper.class);
        assertThat(idMapper.bloomFilter(), equalTo(bloomFilter));
    }

    public void testUpdateThatOmitsModeKeepsIt() throws IOException {
        MapperService mapperService = createMapperService(
            topMapping(b -> b.startObject("_id").field("mode", "columnar").field("bloom_filter", true).endObject())
        );
        merge(mapperService, topMapping(b -> b.startObject("_id").field("bloom_filter", true).endObject()));
        assertThat(
            mapperService.documentMapper().mappingSource().string(),
            containsString("\"_id\":{\"mode\":\"columnar\",\"bloom_filter\":true}")
        );
        IdFieldMapper idMapper = mapperService.mappingLookup().getMapping().getMetadataMapperByClass(ProvidedIdFieldMapper.class);
        assertTrue(idMapper.isColumnarMode());
    }

    public void testBloomFilterRequiresClusterFeature() throws IOException {
        MapperService mapperService = new TestMapperServiceBuilder().clusterSupportsFeature(
            f -> f.equals(MapperFeatures.ID_FIELD_BLOOM_FILTER_MAPPING_ATTRIBUTE) == false
        ).build();
        String mapping = """
            {"_doc":{"_id":{"bloom_filter":true}}}""";

        MapperParsingException e = expectThrows(MapperParsingException.class, () -> merge(mapperService, MAPPING_UPDATE, mapping));
        assertThat(
            e.getMessage(),
            containsString("parameter [bloom_filter] on metadata field [_id] is not supported until all nodes in the cluster support it")
        );

        // An index that has the parameter must always recover.
        merge(mapperService, MAPPING_RECOVERY, mapping);
        IdFieldMapper idMapper = mapperService.mappingLookup().getMapping().getMetadataMapperByClass(ProvidedIdFieldMapper.class);
        assertThat(idMapper.bloomFilter(), equalTo(true));
    }

    public void testModeDoesNotRequireBloomFilterClusterFeature() throws IOException {
        MapperService mapperService = new TestMapperServiceBuilder().clusterSupportsFeature(
            f -> f.equals(MapperFeatures.ID_FIELD_BLOOM_FILTER_MAPPING_ATTRIBUTE) == false
        ).build();
        merge(mapperService, MAPPING_UPDATE, """
            {"_doc":{"_id":{"mode":"columnar"}}}""");
        assertTrue(mapperService.mappingLookup().isColumnarId());
    }

    public void testBloomFilterRejectedInTimeSeriesIndexMode() {
        Settings settings = Settings.builder()
            .put("index.mode", IndexMode.TIME_SERIES.getName())
            .put("index.routing_path", "field")
            .build();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(settings, topMapping(b -> b.startObject("_id").field("bloom_filter", true).endObject()))
        );
        assertThat(e.getMessage(), containsString("_id is not configurable if index mode is time_series"));
    }

    public void testColumnarModeIdLoaderUsesDocValues() throws IOException {
        MapperService mapperService = createMapperService(topMapping(b -> b.startObject("_id").field("mode", "columnar").endObject()));
        IdLoader idLoader = IdLoader.create(mapperService.getIndexSettings(), mapperService.mappingLookup());
        assertThat(idLoader, instanceOf(IdLoader.DocValuesIdLoader.class));
    }

    public void testDefaultModeIdLoaderUsesStoredFields() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {}));
        IdLoader idLoader = IdLoader.create(mapperService.getIndexSettings(), mapperService.mappingLookup());
        assertThat(idLoader, instanceOf(IdLoader.StoredIdLoader.class));
    }

    public void testDocumentModeIdLoaderUsesStoredFields() throws IOException {
        MapperService mapperService = createMapperService(topMapping(b -> b.startObject("_id").field("mode", "document").endObject()));
        IdLoader idLoader = IdLoader.create(mapperService.getIndexSettings(), mapperService.mappingLookup());
        assertThat(idLoader, instanceOf(IdLoader.StoredIdLoader.class));
    }

    public void testColumnarParseRegistersIdColumn() throws Exception {
        MapperService mapperService = createMapperService(mapping(b -> {}));
        ProvidedIdFieldMapper mapper = (ProvidedIdFieldMapper) mapperService.documentMapper().mappers().getMapper(IdFieldMapper.NAME);
        assertNotNull(mapper);
        assertTrue("supportsColumnarParse must be true for _id", mapper.supportsColumnarParse(mapperService.getIndexSettings(), Set.of()));

        IndexRequest[] requests = new IndexRequest[] { new IndexRequest("index").id("doc-1"), new IndexRequest("index").id("doc-2") };
        IndexOperationBatch batch = EngineTestCase.initFromRequests(requests);
        try (
            BatchMappingContext context = new BatchMappingContext(
                batch,
                mapperService.mappingLookup(),
                mapperService.getIndexSettings(),
                new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY))
            )
        ) {
            mapper.preColumnarParse(context);

            final MappedColumns mappedColumns = context.columns();
            Column idColumn = null;
            for (Column column : mappedColumns.toColumnBatch().columns()) {
                if (column.name().equals(IdFieldMapper.NAME)) {
                    idColumn = column;
                }
            }
            assertNotNull("expected an _id column", idColumn);
            assertEquals("must have DOCS inverted index (stored mode)", IndexOptions.DOCS, idColumn.fieldType().indexOptions());
            assertTrue("must be stored", idColumn.fieldType().stored());

            BinaryColumn binaryColumn = (BinaryColumn) idColumn;
            ObjectTupleCursor<BytesRef> cursor = binaryColumn.tuples();
            assertEquals(0, cursor.nextDoc());
            assertEquals(Uid.encodeId("doc-1"), cursor.value());
            assertEquals(1, cursor.nextDoc());
            assertEquals(Uid.encodeId("doc-2"), cursor.value());
            assertEquals(DocIdSetIterator.NO_MORE_DOCS, cursor.nextDoc());
        }
    }
}
