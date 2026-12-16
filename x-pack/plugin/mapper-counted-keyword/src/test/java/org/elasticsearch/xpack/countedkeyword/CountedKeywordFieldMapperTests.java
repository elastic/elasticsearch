/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.countedkeyword;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FilterSortedSetDocValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.store.Directory;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.index.fielddata.IndexOrdinalsFieldData;
import org.elasticsearch.index.fielddata.LeafOrdinalsFieldData;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperTestCase;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.indices.fielddata.cache.IndicesFieldDataCache;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.junit.AssumptionViolatedException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class CountedKeywordFieldMapperTests extends MapperTestCase {
    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return Collections.singletonList(new CountedKeywordMapperPlugin());
    }

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        b.field("type", CountedKeywordFieldMapper.CONTENT_TYPE);
    }

    @Override
    protected Object getSampleValueForDocument() {
        return new String[] { "a", "a", "b", "c" };
    }

    @Override
    protected Object getSampleValueForQuery() {
        return "b";
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return false;
    }

    @Override
    protected boolean supportsStoredFields() {
        return false;
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerConflictCheck("index", b -> b.field("index", false));
    }

    @Override
    protected Object generateRandomInputValue(MappedFieldType ft) {
        return randomBoolean() ? null : randomAlphaOfLengthBetween(1, 10);
    }

    public void testSyntheticSourceSingleNullValue() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            minimalMapping(b);
            b.endObject();
        })).documentMapper();

        String expected = "{}";
        CheckedConsumer<XContentBuilder, IOException> buildInput = b -> {
            b.field("field");
            b.nullValue();
        };

        assertThat(syntheticSource(mapper, buildInput), equalTo(expected));
        assertThat(syntheticSource(mapper, new SourceFilter(new String[] { "field" }, null), buildInput), equalTo(expected));
        assertThat(syntheticSource(mapper, new SourceFilter(null, new String[] { "field" }), buildInput), equalTo("{}"));
    }

    public void testSyntheticSourceManyNullValue() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            minimalMapping(b);
            b.endObject();
        })).documentMapper();

        int nullCount = randomIntBetween(1, 5);

        String expected = "{}";
        CheckedConsumer<XContentBuilder, IOException> buildInput = b -> {
            b.startArray("field");
            for (int i = 0; i < nullCount; i++) {
                b.nullValue();
            }
            b.endArray();
        };

        assertThat(syntheticSource(mapper, buildInput), equalTo(expected));
        assertThat(syntheticSource(mapper, new SourceFilter(new String[] { "field" }, null), buildInput), equalTo(expected));
        assertThat(syntheticSource(mapper, new SourceFilter(null, new String[] { "field" }), buildInput), equalTo("{}"));
    }

    public void testSyntheticSourceIndexLevelKeepArrays() throws IOException {
        SyntheticSourceExample example = syntheticSourceSupportForKeepTests(shouldUseIgnoreMalformed(), Mapper.SourceKeepMode.ARRAYS)
            .example(1);
        XContentBuilder mappings = mapping(b -> {
            b.startObject("field");
            example.mapping().accept(b);
            b.endObject();
        });

        var settings = Settings.builder()
            .put("index.mapping.source.mode", "synthetic")
            .put("index.mapping.synthetic_source_keep", "arrays")
            .build();
        DocumentMapper mapperAll = createMapperService(getVersion(), settings, () -> true, mappings).documentMapper();

        int elementCount = randomIntBetween(2, 5);
        CheckedConsumer<XContentBuilder, IOException> buildInput = (XContentBuilder builder) -> {
            example.buildInputArray(builder, elementCount);
        };

        var builder = XContentFactory.jsonBuilder();
        builder.startObject();
        buildInput.accept(builder);
        builder.endObject();
        String expected = Strings.toString(builder);
        String actual = syntheticSource(mapperAll, buildInput);
        assertThat(actual, equalTo(expected));
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        return new SyntheticSourceSupport() {
            @Override
            public SyntheticSourceExample example(int maxValues) throws IOException {
                if (randomBoolean()) {
                    Tuple<String, String> v = generateValue();
                    return new SyntheticSourceExample(v.v1(), v.v2(), this::mapping);
                }
                int maxNullValues = 5;
                List<Tuple<String, String>> values = randomList(1, maxValues, this::generateValue);
                List<String> in = Stream.concat(values.stream().map(Tuple::v1), randomList(0, maxNullValues, () -> (String) null).stream())
                    .toList();

                in = shuffledList(in);

                List<String> outList = values.stream().map(Tuple::v2).sorted().toList();

                Object out = outList.size() == 1 ? outList.get(0) : outList;
                return new SyntheticSourceExample(in, out, this::mapping);
            }

            private final Set<String> previousValues = new HashSet<>();

            private Tuple<String, String> generateValue() {
                String v;
                if (previousValues.size() > 0 && randomBoolean()) {
                    v = randomFrom(previousValues);
                } else {
                    v = ESTestCase.randomAlphaOfLength(5);
                    previousValues.add(v);
                }
                return Tuple.tuple(v, v);
            }

            private void mapping(XContentBuilder b) throws IOException {
                minimalMapping(b);
            }

            @Override
            public List<SyntheticSourceInvalidExample> invalidExample() throws IOException {
                return List.of();
            }
        };
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        throw new AssumptionViolatedException("not supported");
    }

    public void testDottedFieldNames() throws IOException {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("dotted.field");
            b.field("type", CountedKeywordFieldMapper.CONTENT_TYPE);
            b.endObject();
        }));
        ParsedDocument doc = mapper.parse(source(b -> b.field("dotted.field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("dotted.field");
        assertEquals(1, fields.size());
    }

    @Override
    protected List<SortShortcutSupport> getSortShortcutSupport() {
        return List.of();
    }

    @Override
    protected boolean supportsDocValuesSkippers() {
        return false;
    }

    public void testImmenseValueIsRejected() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        String value = randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH + between(1, 100));
        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> b.field("field", value))));
        assertThat(e.getCause().getMessage(), containsString("immense term in field=\"field\""));
        expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> b.array("field", "short", value))));
    }

    public void testValueAtTermLimitIsAccepted() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        String value = randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH);
        assertNotNull(mapper.parse(source(b -> b.field("field", value))).rootDoc().getField("field"));
    }

    public void testOrdinalsReadersFromOneLeafKeepIndependentState() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        ParsedDocument first = mapperService.documentMapper().parse(source(b -> b.array("field", "a", "a", "b")));
        ParsedDocument second = mapperService.documentMapper().parse(source(b -> b.array("field", "x", "y")));
        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(first.rootDoc());
            iw.addDocument(second.rootDoc());
        }, reader -> {
            IndexOrdinalsFieldData fieldData = (IndexOrdinalsFieldData) mapperService.fieldType("field")
                .fielddataBuilder(FieldDataContext.noRuntimeFields("test", "test"))
                .build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService());
            AtomicReference<CheckedRunnable<IOException>> afterNextOrd = new AtomicReference<>();
            LeafReader interleavingReader = interleavingReader(reader.leaves().get(0).reader(), afterNextOrd);
            LeafOrdinalsFieldData leafData = fieldData.load(interleavingReader.getContext());
            SortedSetDocValues firstReader = leafData.getOrdinalsValues();
            SortedSetDocValues secondReader = leafData.getOrdinalsValues();

            afterNextOrd.set(() -> assertTrue(secondReader.advanceExact(1)));
            assertTrue(firstReader.advanceExact(0));

            assertEquals(List.of("a", "a", "b"), values(firstReader));
            assertEquals(List.of("x", "y"), values(secondReader));
        });
    }

    public void testGlobalOrdinalsConsumersKeepIndependentState() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        ParsedDocument first = mapperService.documentMapper().parse(source(b -> b.array("field", "a", "a", "b")));
        ParsedDocument second = mapperService.documentMapper().parse(source(b -> b.array("field", "x", "y")));
        try (Directory directory = newDirectory()) {
            try (IndexWriter iw = new IndexWriter(directory, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
                iw.addDocument(first.rootDoc());
                iw.commit();
                iw.addDocument(second.rootDoc());
                iw.commit();
            }
            AtomicReference<CheckedRunnable<IOException>> afterNextOrd = new AtomicReference<>();
            DirectoryReader interleavingReader = new FilterDirectoryReader(
                DirectoryReader.open(directory),
                new FilterDirectoryReader.SubReaderWrapper() {
                    @Override
                    public LeafReader wrap(LeafReader reader) {
                        return interleavingReader(reader, afterNextOrd);
                    }
                }
            ) {
                @Override
                protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CacheHelper getReaderCacheHelper() {
                    return in.getReaderCacheHelper();
                }
            };
            try (DirectoryReader reader = ElasticsearchDirectoryReader.wrap(interleavingReader, new ShardId("index", "uuid", 0))) {
                assertEquals(2, reader.leaves().size());
                IndexFieldDataCache cache = new IndicesFieldDataCache(Settings.EMPTY, new IndexFieldDataCache.Listener() {})
                    .buildIndexFieldDataCache(new IndexFieldDataCache.Listener() {}, new Index("index", "uuid"), "field");
                IndexOrdinalsFieldData fieldData = (IndexOrdinalsFieldData) mapperService.fieldType("field")
                    .fielddataBuilder(FieldDataContext.noRuntimeFields("test", "test"))
                    .build(cache, new NoneCircuitBreakerService());
                SortedSetDocValues firstConsumer = fieldData.loadGlobal(reader).load(reader.leaves().get(0)).getOrdinalsValues();
                SortedSetDocValues secondConsumer = fieldData.loadGlobal(reader).load(reader.leaves().get(0)).getOrdinalsValues();

                afterNextOrd.set(() -> assertTrue(secondConsumer.advanceExact(0)));
                assertTrue(firstConsumer.advanceExact(0));

                assertEquals(List.of("a", "a", "b"), values(firstConsumer));
                assertEquals(List.of("a", "a", "b"), values(secondConsumer));
            }
        }
    }

    private static LeafReader interleavingReader(LeafReader in, AtomicReference<CheckedRunnable<IOException>> afterNextOrd) {
        return new FilterLeafReader(in) {
            @Override
            public SortedSetDocValues getSortedSetDocValues(String field) throws IOException {
                SortedSetDocValues values = super.getSortedSetDocValues(field);
                return values == null ? null : new FilterSortedSetDocValues(values) {
                    @Override
                    public long nextOrd() throws IOException {
                        long ord = super.nextOrd();
                        CheckedRunnable<IOException> hook = afterNextOrd.getAndSet(null);
                        if (hook != null) {
                            hook.run();
                        }
                        return ord;
                    }
                };
            }

            @Override
            public CacheHelper getCoreCacheHelper() {
                return in.getCoreCacheHelper();
            }

            @Override
            public CacheHelper getReaderCacheHelper() {
                return in.getReaderCacheHelper();
            }
        };
    }

    private static List<String> values(SortedSetDocValues docValues) throws IOException {
        List<String> values = new ArrayList<>();
        for (int i = 0, count = docValues.docValueCount(); i < count; i++) {
            values.add(docValues.lookupOrd(docValues.nextOrd()).utf8ToString());
        }
        return values;
    }
}
