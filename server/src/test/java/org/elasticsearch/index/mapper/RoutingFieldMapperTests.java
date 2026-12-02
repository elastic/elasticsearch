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
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.SliceSelection;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.engine.IndexOperationBatch;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.lucene.document.XSortedSkipperScorerSupplier;
import org.elasticsearch.lucene.queries.XSortedSetDocValuesRangeQuery;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.sourcebatch.MappedColumns;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class RoutingFieldMapperTests extends MetadataMapperTestCase {

    @Override
    protected String fieldName() {
        return RoutingFieldMapper.NAME;
    }

    @Override
    protected boolean isConfigurable() {
        return true;
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerConflictCheck("required", b -> b.field("required", true));
        checker.registerConflictCheck("doc_values", b -> b.field("doc_values", true));
    }

    public void testRoutingMapper() throws Exception {
        DocumentMapper docMapper = createDocumentMapper(mapping(b -> {}));

        ParsedDocument doc = docMapper.parse(
            new SourceToParse(
                "1",
                BytesReference.bytes(XContentFactory.jsonBuilder().startObject().field("field", "value").endObject()),
                XContentType.JSON,
                "routing_value"
            )
        );

        assertThat(doc.rootDoc().get("_routing"), equalTo("routing_value"));
        assertThat(doc.rootDoc().get("field"), equalTo("value"));
    }

    public void testIncludeInObjectNotAllowed() throws Exception {
        DocumentMapper docMapper = createDocumentMapper(mapping(b -> {}));
        Exception e = expectThrows(DocumentParsingException.class, () -> docMapper.parse(source(b -> b.field("_routing", "foo"))));

        assertThat(e.getCause().getMessage(), containsString("Field [_routing] is a metadata field and cannot be added inside a document"));
    }

    public void testFetchRoutingFieldValue() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {}));
        withLuceneIndex(
            mapperService,
            iw -> { iw.addDocument(mapperService.documentMapper().parse(source("1", b -> {}, "abcd")).rootDoc()); },
            iw -> {
                SearchLookup lookup = new SearchLookup(mapperService::fieldType, fieldDataLookup(mapperService), (ctx, doc) -> null);
                SearchExecutionContext searchExecutionContext = mock(SearchExecutionContext.class);
                when(searchExecutionContext.lookup()).thenReturn(lookup);
                RoutingFieldMapper.RoutingFieldType ft = (RoutingFieldMapper.RoutingFieldType) mapperService.fieldType("_routing");
                ValueFetcher valueFetcher = ft.valueFetcher(searchExecutionContext, null);
                IndexSearcher searcher = newSearcher(iw);
                LeafReaderContext context = searcher.getIndexReader().leaves().get(0);
                valueFetcher.setNextReader(context);
                assertEquals(List.of("abcd"), valueFetcher.fetchValues(Source.empty(XContentType.JSON), 0, new ArrayList<>()));
            }
        );
    }

    public void testDocValuesDefaultIsFalse() throws Exception {
        DocumentMapper docMapper = createDocumentMapper(mapping(b -> {}));
        RoutingFieldMapper mapper = (RoutingFieldMapper) docMapper.mappers().getMapper("_routing");
        assertNotNull(mapper);
        assertFalse("doc_values should default to false", mapper.docValues());
    }

    public void testDocValuesCanBeEnabled() throws Exception {
        DocumentMapper docMapper = createDocumentMapper(topMapping(b -> b.startObject("_routing").field("doc_values", true).endObject()));
        RoutingFieldMapper mapper = (RoutingFieldMapper) docMapper.mappers().getMapper("_routing");
        assertNotNull(mapper);
        assertTrue("doc_values should be true when configured", mapper.docValues());
    }

    public void testDocValuesEnabledIfIndexModeIsColumnar() throws Exception {
        var mapperService = createMapperService(Settings.builder().put("index.mode", "columnar").build(), topMapping(b -> {}));
        DocumentMapper docMapper = mapperService.documentMapper();
        RoutingFieldMapper mapper = (RoutingFieldMapper) docMapper.mappers().getMapper("_routing");
        assertNotNull(mapper);
        assertTrue("doc_values should be true when configured", mapper.docValues());
    }

    public void testDocValuesFalseIsIgnoredInColumnar() throws Exception {
        String mode = randomFrom("columnar", "logsdb_columnar");
        var mapperService = createMapperService(
            Settings.builder().put("index.mode", mode).build(),
            topMapping(b -> b.startObject("_routing").field("doc_values", false).endObject())
        );
        RoutingFieldMapper mapper = (RoutingFieldMapper) mapperService.documentMapper().mappers().getMapper("_routing");
        assertTrue("doc_values:false must be ignored in columnar", mapper.docValues());
        assertThat(mapperService.documentMapper().mappingSource().toString(), not(containsString("doc_values")));
        assertWarnings(
            "The [doc_values] parameter of field [_routing] is ignored in columnar index modes, because doc values are "
                + "always enabled. Remove the parameter."
        );
    }

    /**
     * Only {@code doc_values: false} is a deprecated no-op in columnar; an explicit {@code true} is the default and must not warn
     * (unexpected deprecation warnings fail the test in {@code ensureNoWarnings}).
     */
    public void testDocValuesTrueDoesNotWarnInColumnar() throws Exception {
        var mapperService = createMapperService(
            Settings.builder().put("index.mode", randomFrom("columnar", "logsdb_columnar")).build(),
            topMapping(b -> b.startObject("_routing").field("doc_values", true).endObject())
        );
        RoutingFieldMapper mapper = (RoutingFieldMapper) mapperService.documentMapper().mappers().getMapper("_routing");
        assertTrue(mapper.docValues());
    }

    public void testDocValuesFalseIsHonoredInColumnarBeforeNoOpVersion() throws Exception {
        for (IndexVersion version : List.of(
            IndexVersionUtils.getPreviousVersion(IndexVersions.ROUTING_DOC_VALUES_NO_OP_IN_COLUMNAR),
            IndexVersions.DOC_VALUES_NO_OP_IN_COLUMNAR_ALL_MAPPERS
        )) {
            var mapperService = createMapperService(
                version,
                Settings.builder().put("index.mode", "columnar").build(),
                topMapping(b -> b.startObject("_routing").field("doc_values", false).endObject())
            );
            RoutingFieldMapper mapper = (RoutingFieldMapper) mapperService.documentMapper().mappers().getMapper("_routing");
            assertFalse("version " + version, mapper.docValues());
        }
    }

    public void testDocValuesRoutingStoresAsSortedDocValues() throws Exception {
        DocumentMapper docMapper = createDocumentMapper(topMapping(b -> b.startObject("_routing").field("doc_values", true).endObject()));

        ParsedDocument doc = docMapper.parse(
            new SourceToParse(
                "1",
                BytesReference.bytes(XContentFactory.jsonBuilder().startObject().field("field", "value").endObject()),
                XContentType.JSON,
                "routing_value"
            )
        );

        List<IndexableField> routingFields = doc.rootDoc().getFields("_routing");
        // expect exactly one field: sorted doc values with skip index, no inverted index
        assertEquals("expected exactly one _routing field (doc values only)", 1, routingFields.size());

        IndexableField dvField = routingFields.get(0);
        assertEquals("doc values type must be SORTED", DocValuesType.SORTED, dvField.fieldType().docValuesType());
        assertEquals("must have no inverted index", IndexOptions.NONE, dvField.fieldType().indexOptions());
        assertFalse("must not be stored", dvField.fieldType().stored());
    }

    public void testDocValuesRoutingNoValue() throws Exception {
        DocumentMapper docMapper = createDocumentMapper(topMapping(b -> b.startObject("_routing").field("doc_values", true).endObject()));

        ParsedDocument doc = docMapper.parse(
            new SourceToParse(
                "1",
                BytesReference.bytes(XContentFactory.jsonBuilder().startObject().field("field", "value").endObject()),
                XContentType.JSON,
                null // no routing
            )
        );

        assertEquals("no routing fields when routing value is absent", 0, doc.rootDoc().getFields("_routing").size());
    }

    public void testBuilderReturnsExpectedSingleton() {
        for (boolean requiredByDefault : new boolean[] { false, true }) {
            for (boolean docValuesEnabledByDefault : new boolean[] { false, true }) {
                for (boolean required : new boolean[] { false, true }) {
                    for (boolean docValues : new boolean[] { false, true }) {
                        String desc = "requiredByDefault="
                            + requiredByDefault
                            + " docValuesEnabledByDefault="
                            + docValuesEnabledByDefault
                            + " required="
                            + required
                            + " docValues="
                            + docValues;

                        RoutingFieldMapper first = buildRoutingMapper(requiredByDefault, docValuesEnabledByDefault, required, docValues);
                        RoutingFieldMapper second = buildRoutingMapper(requiredByDefault, docValuesEnabledByDefault, required, docValues);
                        assertSame(desc + " (two builds should return the same singleton)", first, second);
                        assertSame(
                            desc + " (build must match InstancesLookup)",
                            RoutingFieldMapper.InstancesLookup.lookup(required, docValues, requiredByDefault),
                            first
                        );
                    }
                }
            }
        }
    }

    private static RoutingFieldMapper buildRoutingMapper(
        boolean requiredByDefault,
        boolean docValuesEnabledByDefault,
        boolean required,
        boolean docValues
    ) {
        RoutingFieldMapper.Builder builder = new RoutingFieldMapper.Builder(requiredByDefault, docValuesEnabledByDefault);
        builder.required.setValue(required);
        builder.docValues.setValue(docValues);
        return builder.build();
    }

    public void testFetchDocValuesRoutingFieldValue() throws IOException {
        MapperService mapperService = createMapperService(topMapping(b -> b.startObject("_routing").field("doc_values", true).endObject()));
        withLuceneIndex(
            mapperService,
            iw -> { iw.addDocument(mapperService.documentMapper().parse(source("1", b -> {}, "abcd")).rootDoc()); },
            iw -> {
                SearchExecutionContext searchExecutionContext = createSearchExecutionContext(mapperService, newSearcher(iw));
                RoutingFieldMapper.RoutingFieldType ft = (RoutingFieldMapper.RoutingFieldType) mapperService.fieldType("_routing");
                ValueFetcher valueFetcher = ft.valueFetcher(searchExecutionContext, null);
                IndexSearcher searcher = newSearcher(iw);
                LeafReaderContext context = searcher.getIndexReader().leaves().get(0);
                valueFetcher.setNextReader(context);
                assertEquals(List.of("abcd"), valueFetcher.fetchValues(Source.empty(XContentType.JSON), 0, new ArrayList<>()));
            }
        );
    }

    /**
     * A slice-enabled index requires routing by default, but that is a property of the index settings, not of the mapping: the
     * default is not written to the mapping source, so a plain index with the same fields has the same source and, in the cluster
     * state, shares the {@link MappingMetadata} instance by the hash of that source. The shared instance must say what the source
     * says, and {@link IndexMetadata#isRoutingRequired()} adds the settings (see
     * https://github.com/elastic/elasticsearch/issues/167192).
     */
    public void testSliceEnabledRequiresRoutingThroughIndexMetadata() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());

        Settings sliced = Settings.builder().put(getIndexSettings()).put(IndexSettings.SLICE_ENABLED.getKey(), true).build();
        DocumentMapper slicedMapper = createMapperService(sliced, mapping(b -> b.startObject("field").field("type", "keyword").endObject()))
            .documentMapper();
        DocumentMapper plainMapper = createMapperService(mapping(b -> b.startObject("field").field("type", "keyword").endObject()))
            .documentMapper();
        assertTrue(slicedMapper.routingFieldMapper().required());
        assertFalse(plainMapper.routingFieldMapper().required());

        // the default is not written, so the sources, and with them the hashes that share mappings across indices, are the same
        assertThat(slicedMapper.mappingSource().string(), not(containsString("_routing")));
        assertThat(slicedMapper.mappingSource(), equalTo(plainMapper.mappingSource()));

        // the mapping metadata says what the source says, whether built from the mapper or read back from the source alone
        MappingMetadata slicedMapping = new MappingMetadata(slicedMapper);
        assertFalse(slicedMapping.routingRequired());
        assertFalse(new MappingMetadata(slicedMapper.mappingSource()).routingRequired());
        assertThat(slicedMapping, equalTo(new MappingMetadata(plainMapper)));

        // the index metadata adds the settings, also for a mapping instance shared with a plain index
        assertTrue(indexMetadata("sliced", sliced, slicedMapping).isRoutingRequired());
        assertFalse(indexMetadata("plain", getIndexSettings(), slicedMapping).isRoutingRequired());
    }

    /**
     * Routing required explicitly in the mapping is written to the source and is what the mapping metadata says, with or without
     * the slice setting.
     */
    public void testExplicitRequiredRoutingIsInSource() throws Exception {
        Settings settings = getIndexSettings();
        if (SliceIndexing.SLICE_FEATURE_FLAG.isEnabled() && randomBoolean()) {
            settings = Settings.builder().put(settings).put(IndexSettings.SLICE_ENABLED.getKey(), true).build();
        }
        DocumentMapper mapper = createMapperService(
            settings,
            topMapping(b -> b.startObject("_routing").field("required", true).endObject())
        ).documentMapper();
        assertTrue(mapper.routingFieldMapper().required());
        MappingMetadata mapping = new MappingMetadata(mapper);
        assertThat(mapping.routingRequired(), equalTo(IndexSettings.SLICE_ENABLED.get(settings) == false));
        assertThat(mapping, equalTo(new MappingMetadata(mapper.mappingSource())));
        assertTrue(indexMetadata("index", settings, mapping).isRoutingRequired());
    }

    private static IndexMetadata indexMetadata(String name, Settings settings, MappingMetadata mapping) {
        return IndexMetadata.builder(name).settings(settings).numberOfShards(1).numberOfReplicas(0).putMapping(mapping).build();
    }

    public void testSliceEnabledWritesRoutingOnNestedDocuments() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());

        Settings settings = Settings.builder()
            .put(getIndexSettings())
            .put(IndexSettings.SLICE_ENABLED.getKey(), true)

            .build();
        MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("n");
            b.field("type", "nested");
            b.startObject("properties");
            b.startObject("k").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));

        ParsedDocument doc = mapperService.documentMapper().parse(source("1", b -> {
            b.startArray("n");
            b.startObject().field("k", "v1").endObject();
            b.startObject().field("k", "v2").endObject();
            b.endArray();
        }, "routing_value"));

        assertEquals("expected nested docs and one root doc", 3, doc.docs().size());
        for (LuceneDocument luceneDocument : doc.docs()) {
            assertRoutingStoredAsDocValues(luceneDocument, "routing_value");
        }
    }

    /**
     * The slice filter of the search execution context matches the root and nested documents of the selected slices only.
     */
    public void testSliceFilterMatchesSelectedSlices() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());

        Settings settings = Settings.builder().put(getIndexSettings()).put(IndexSettings.SLICE_ENABLED.getKey(), true).build();
        MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("n");
            b.field("type", "nested");
            b.startObject("properties");
            b.startObject("k").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));

        withLuceneIndex(mapperService, iw -> {
            // one root document and one nested document for each of the slices
            for (String slice : List.of("s1", "s2", "s3")) {
                ParsedDocument parsed = mapperService.documentMapper()
                    .parse(source("1", b -> b.startArray("n").startObject().field("k", "v").endObject().endArray(), slice));
                assertEquals(2, parsed.docs().size());
                for (LuceneDocument doc : parsed.docs()) {
                    iw.addDocument(doc);
                }
            }
        }, reader -> {
            IndexSearcher searcher = newSearcher(reader);
            SearchExecutionContext context = createSearchExecutionContext(mapperService, searcher);

            assertNull(context.sliceFilter());

            context.setSliceSelection(SliceSelection.of(List.of("s1")));
            assertEquals(2, searcher.count(context.sliceFilter()));
            context.setSliceSelection(SliceSelection.of(List.of("s1", "s3")));
            assertEquals(4, searcher.count(context.sliceFilter()));
            context.setSliceSelection(SliceSelection.of(List.of("unknown")));
            assertEquals(0, searcher.count(context.sliceFilter()));

            context.setSliceSelection(SliceSelection.of(List.of("s2")));
            SearchExecutionContext copy = new SearchExecutionContext(context);
            assertEquals(context.sliceSelection(), copy.sliceSelection());
            assertEquals(2, searcher.count(copy.sliceFilter()));
        });
    }

    /**
     * An index without slices has no document in any slice, whatever the routing of its documents.
     */
    public void testSliceFilterMatchesNothingWithoutSlices() throws Exception {
        MapperService mapperService = createMapperService(mapping(b -> {}));
        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(mapperService.documentMapper().parse(source("1", b -> {}, "s1")).rootDoc());
            iw.addDocument(mapperService.documentMapper().parse(source("2", b -> {}, null)).rootDoc());
        }, reader -> {
            IndexSearcher searcher = newSearcher(reader);
            SearchExecutionContext context = createSearchExecutionContext(mapperService, searcher);
            assertNull(context.sliceFilter());
            context.setSliceSelection(SliceSelection.of(List.of("s1")));
            assertEquals(0, searcher.count(context.sliceFilter()));
        });
    }

    /**
     * The slice filter targets {@code _slice_key} so each segment answers it through the index sort instead of
     * scanning {@code _routing} doc values laid out in hash order.
     */
    public void testSliceFilterUsesIndexSortScorer() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());

        Settings settings = Settings.builder().put(getIndexSettings()).put(IndexSettings.SLICE_ENABLED.getKey(), true).build();
        MapperService mapperService = createMapperService(settings, mapping(b -> {}));

        withLuceneIndex(mapperService, iw -> {
            for (String slice : List.of("s1", "s2", "s3")) {
                for (int d = 0; d < 5; d++) {
                    iw.addDocument(mapperService.documentMapper().parse(source(slice + d, b -> {}, slice)).rootDoc());
                }
            }
        }, reader -> {
            // the query cache would wrap the scorer supplier and hide its type
            IndexSearcher searcher = new IndexSearcher(reader);
            searcher.setQueryCache(null);
            SearchExecutionContext context = createSearchExecutionContext(mapperService, searcher);

            context.setSliceSelection(SliceSelection.of(List.of("s1")));
            Query filter = context.sliceFilter();
            assertEquals(
                XSortedSetDocValuesRangeQuery.newSlowExactQuery(SliceIndexing.SLICE_KEY_FIELD_NAME, SliceIndexing.encodeSliceKey("s1")),
                filter
            );
            assertEquals(5, searcher.count(filter));

            Weight weight = searcher.createWeight(searcher.rewrite(filter), ScoreMode.COMPLETE_NO_SCORES, 1f);
            assertFalse(reader.leaves().isEmpty());
            for (LeafReaderContext leaf : reader.leaves()) {
                assertThat(weight.scorerSupplier(leaf), instanceOf(XSortedSkipperScorerSupplier.class));
            }

            // several slices become one exact query per slice
            context.setSliceSelection(SliceSelection.of(List.of("s1", "s3")));
            assertEquals(
                new ConstantScoreQuery(
                    new BooleanQuery.Builder().add(
                        XSortedSetDocValuesRangeQuery.newSlowExactQuery(
                            SliceIndexing.SLICE_KEY_FIELD_NAME,
                            SliceIndexing.encodeSliceKey("s1")
                        ),
                        BooleanClause.Occur.SHOULD
                    )
                        .add(
                            XSortedSetDocValuesRangeQuery.newSlowExactQuery(
                                SliceIndexing.SLICE_KEY_FIELD_NAME,
                                SliceIndexing.encodeSliceKey("s3")
                            ),
                            BooleanClause.Occur.SHOULD
                        )
                        .build()
                ),
                context.sliceFilter()
            );
            assertEquals(10, searcher.count(context.sliceFilter()));
        });
    }

    public void testSliceEnabledIncludeInParentDoesNotDuplicateRootRouting() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());

        Settings settings = Settings.builder()
            .put(getIndexSettings())
            .put(IndexSettings.SLICE_ENABLED.getKey(), true)

            .build();
        MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("n");
            b.field("type", "nested");
            b.field("include_in_parent", true);
            b.startObject("properties");
            b.startObject("k").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));

        ParsedDocument doc = mapperService.documentMapper().parse(source("1", b -> {
            b.startArray("n");
            b.startObject().field("k", "v1").endObject();
            b.startObject().field("k", "v2").endObject();
            b.endArray();
        }, "routing_value"));

        for (int i = 0; i < doc.docs().size() - 1; i++) {
            assertRoutingStoredAsDocValues(doc.docs().get(i), "routing_value");
        }
        assertRoutingStoredAsDocValues(doc.rootDoc(), "routing_value");
    }

    public void testBlockLoaderStoredField() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {}));
        MappedFieldType ft = mapperService.fieldType("_routing");
        assertNotNull("RoutingFieldType should provide a non-null BlockLoader", ft.blockLoader(new DummyBlockLoaderContext("test")));
        assertThat(
            "stored-field routing should use BytesFromStringsBlockLoader",
            ft.blockLoader(new DummyBlockLoaderContext("test")),
            instanceOf(BlockStoredFieldsReader.BytesFromStringsBlockLoader.class)
        );
    }

    public void testBlockLoaderDocValues() throws IOException {
        MapperService mapperService = createMapperService(topMapping(b -> b.startObject("_routing").field("doc_values", true).endObject()));
        MappedFieldType ft = mapperService.fieldType("_routing");
        assertNotNull(
            "doc-values RoutingFieldType should provide a non-null BlockLoader",
            ft.blockLoader(new DummyBlockLoaderContext("test"))
        );
        assertThat(
            "doc-values routing should use BytesRefsFromOrdsBlockLoader",
            ft.blockLoader(new DummyBlockLoaderContext("test")),
            instanceOf(org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromOrdsBlockLoader.class)
        );
    }

    public void testDocValuesWildcardQueryUsesDvRewrite() throws IOException {
        MapperService mapperService = createMapperService(topMapping(b -> b.startObject("_routing").field("doc_values", true).endObject()));
        MappedFieldType ft = mapperService.fieldType("_routing");
        SearchExecutionContext ctx = createSearchExecutionContext(mapperService);
        Query q = ft.wildcardQuery("s1*", MultiTermQuery.DOC_VALUES_REWRITE, false, ctx);
        assertNotNull("wildcardQuery on doc-values routing must not be null", q);
    }

    public void testDocValuesRegexpQueryUsesDvRewrite() throws IOException {
        MapperService mapperService = createMapperService(topMapping(b -> b.startObject("_routing").field("doc_values", true).endObject()));
        MappedFieldType ft = mapperService.fieldType("_routing");
        SearchExecutionContext ctx = createSearchExecutionContext(mapperService);
        Query q = ft.regexpQuery("s.*", 0, 0, 10000, MultiTermQuery.DOC_VALUES_REWRITE, ctx);
        assertNotNull("regexpQuery on doc-values routing must not be null", q);
    }

    public void testDocValuesColumnarParseStoresSortedDocValues() throws Exception {
        MapperService mapperService = createMapperService(topMapping(b -> b.startObject("_routing").field("doc_values", true).endObject()));
        RoutingFieldMapper mapper = (RoutingFieldMapper) mapperService.documentMapper().mappers().getMapper("_routing");
        assertNotNull(mapper);
        assertTrue(
            "supportsColumnarParse must be true for doc_values routing",
            mapper.supportsColumnarParse(mapperService.getIndexSettings(), Set.of())
        );

        IndexRequest[] requests = new IndexRequest[] {
            new IndexRequest("index").id("1").routing("route-a"),
            new IndexRequest("index").id("2") };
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
            Column routingColumn = null;
            for (Column column : mappedColumns.toColumnBatch().columns()) {
                if (column.name().equals(RoutingFieldMapper.NAME)) {
                    routingColumn = column;
                }
            }
            assertNotNull("expected a _routing column", routingColumn);
            assertEquals("doc values type must be SORTED", DocValuesType.SORTED, routingColumn.fieldType().docValuesType());
            assertEquals("must have no inverted index", IndexOptions.NONE, routingColumn.fieldType().indexOptions());
            assertFalse("must not be stored", routingColumn.fieldType().stored());

            BinaryColumn binaryColumn = (BinaryColumn) routingColumn;
            ObjectTupleCursor<BytesRef> cursor = binaryColumn.tuples();
            assertEquals(0, cursor.nextDoc());
            assertEquals(new BytesRef("route-a"), cursor.value());
            assertEquals(DocIdSetIterator.NO_MORE_DOCS, cursor.nextDoc());
        }
    }

    private static void assertRoutingStoredAsDocValues(LuceneDocument document, String routing) {
        List<IndexableField> routingFields = document.getFields(RoutingFieldMapper.NAME);
        assertEquals("expected exactly one _routing field", 1, routingFields.size());
        IndexableField routingField = routingFields.get(0);
        assertEquals("routing value mismatch", routing, routingField.binaryValue().utf8ToString());
        assertEquals("doc values type must be SORTED", DocValuesType.SORTED, routingField.fieldType().docValuesType());
        assertEquals("must have no inverted index", IndexOptions.NONE, routingField.fieldType().indexOptions());
        assertFalse("must not be stored", routingField.fieldType().stored());
    }
}
