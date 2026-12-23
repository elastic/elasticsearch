/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.stats;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.DoubleField;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FloatField;
import org.apache.lucene.document.IntField;
import org.apache.lucene.document.LongField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Rounding;
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.analysis.LowercaseNormalizer;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.DocumentSubsetBitsetCache;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.DocumentSubsetReader;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plugin.EsqlSearchExecutionContext;
import org.junit.After;
import org.junit.Before;

import java.io.Closeable;
import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.index.mapper.DateFieldMapper.DateFieldType;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.dateNanosToLong;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.dateTimeToLong;
import static org.hamcrest.Matchers.is;

public class SearchContextStatsTests extends MapperServiceTestCase {
    private final Directory directory = newDirectory();
    private SearchStats searchStats;
    private List<MapperService> mapperServices;
    private List<IndexReader> readers;
    private long minMillis, maxMillis, minNanos, maxNanos;

    @Before
    public void setup() throws IOException {
        int indexCount = randomIntBetween(1, 5);
        List<SearchExecutionContext> contexts = new ArrayList<>(indexCount);
        mapperServices = new ArrayList<>(indexCount);
        readers = new ArrayList<>(indexCount);
        maxMillis = minMillis = dateTimeToLong("2025-01-01T00:00:01");
        maxNanos = minNanos = dateNanosToLong("2025-01-01T00:00:01");

        MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
        // create one or more index, so that there is one or more SearchExecutionContext in SearchStats
        for (int i = 0; i < indexCount; i++) {
            // Start with millis/nanos, numeric and keyword types in the index mapping, more data types can be covered later if needed.
            // SearchContextStats returns min/max for millis and nanos only currently, null is returned for the other types min and max.
            MapperService mapperService;
            if (i == 0) {
                mapperService = mapperHelper.createMapperService("""
                    {
                        "doc": { "properties": {
                            "byteField": { "type": "byte" },
                            "shortField": { "type": "short" },
                            "intField": { "type": "integer" },
                            "longField": { "type": "long" },
                            "floatField": { "type": "float" },
                            "doubleField": { "type": "double" },
                            "dateField": { "type": "date" },
                            "dateNanosField": { "type": "date_nanos" },
                            "keywordField": { "type": "keyword" },
                            "maybeMixedField": { "type": "long" }
                        }}
                    }""");
            } else {
                mapperService = mapperHelper.createMapperService("""
                    {
                        "doc": { "properties": {
                            "byteField": { "type": "byte" },
                            "shortField": { "type": "short" },
                            "intField": { "type": "integer" },
                            "longField": { "type": "long" },
                            "floatField": { "type": "float" },
                            "doubleField": { "type": "double" },
                            "dateField": { "type": "date" },
                            "dateNanosField": { "type": "date_nanos" },
                            "maybeMixedField": { "type": "date" }
                        }}
                    }""");
            }
            mapperServices.add(mapperService);

            int perIndexDocumentCount = randomIntBetween(1, 5);
            IndexReader reader;
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), directory)) {
                List<Byte> byteValues = randomList(perIndexDocumentCount, perIndexDocumentCount, ESTestCase::randomByte);
                List<Short> shortValues = randomList(perIndexDocumentCount, perIndexDocumentCount, ESTestCase::randomShort);
                List<Integer> intValues = randomList(perIndexDocumentCount, perIndexDocumentCount, ESTestCase::randomInt);
                List<Long> longValues = randomList(perIndexDocumentCount, perIndexDocumentCount, ESTestCase::randomLong);
                List<Float> floatValues = randomList(perIndexDocumentCount, perIndexDocumentCount, ESTestCase::randomFloat);
                List<Double> doubleValues = randomList(perIndexDocumentCount, perIndexDocumentCount, ESTestCase::randomDouble);
                List<String> keywordValues = randomList(perIndexDocumentCount, perIndexDocumentCount, () -> randomAlphaOfLength(5));

                for (int j = 0; j < perIndexDocumentCount; j++) {
                    long millis = minMillis + (j == 0 ? 0 : randomInt(1000));
                    long nanos = minNanos + (j == 0 ? 0 : randomInt(1000));
                    maxMillis = Math.max(millis, maxMillis);
                    maxNanos = Math.max(nanos, maxNanos);
                    minMillis = Math.min(millis, minMillis);
                    minNanos = Math.min(nanos, minNanos);
                    writer.addDocument(
                        List.of(
                            new IntField("byteField", byteValues.get(j), Field.Store.NO),
                            new IntField("shortField", shortValues.get(j), Field.Store.NO),
                            new IntField("intField", intValues.get(j), Field.Store.NO),
                            new LongField("longField", longValues.get(j), Field.Store.NO),
                            new FloatField("floatField", floatValues.get(j), Field.Store.NO),
                            new DoubleField("doubleField", doubleValues.get(j), Field.Store.NO),
                            new LongField("dateField", millis, Field.Store.NO),
                            new LongField("dateNanosField", nanos, Field.Store.NO),
                            new StringField("keywordField", keywordValues.get(j), Field.Store.NO),
                            new LongField("maybeMixedField", millis, Field.Store.NO)
                        )
                    );
                }
                reader = writer.getReader();
                readers.add(reader);
            }
            // create SearchExecutionContext for each index
            SearchExecutionContext context = mapperHelper.createSearchExecutionContext(mapperService, newSearcher(reader));
            contexts.add(context);
        }
        // create SearchContextStats
        searchStats = SearchContextStats.from(contexts);
    }

    public void testMinMax() {
        List<String> fields = List.of(
            "byteField",
            "shortField",
            "intField",
            "longField",
            "floatField",
            "doubleField",
            "dateField",
            "dateNanosField",
            "keywordField"
        );
        for (String field : fields) {
            Object min = searchStats.min(new FieldAttribute.FieldName(field));
            Object max = searchStats.max(new FieldAttribute.FieldName(field));
            if (field.startsWith("date") == false) {
                assertNull(min);
                assertNull(max);
            } else if (field.equals("dateField")) {
                assertEquals(minMillis, min);
                assertEquals(maxMillis, max);
            } else if (field.equals("dateNanosField")) {
                assertEquals(minNanos, min);
                assertEquals(maxNanos, max);
            }
        }
    }

    public void testPointValuesMinMaxDoesNotReturnSentinelValues() throws IOException {
        final MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
        final List<SearchExecutionContext> contexts = new ArrayList<>();
        final List<Closeable> toClose = new ArrayList<>();

        try {
            for (int i = 0; i < randomIntBetween(5, 10); i++) {
                final MapperService mapperService = mapperHelper.createMapperService("""
                    { "doc": { "properties": { "date": { "type": "date" }, "keyword": { "type": "keyword" }}}}""");
                assertFalse(((DateFieldType) mapperService.fieldType("date")).hasDocValuesSkipper());
                final Directory dir = newDirectory();
                final IndexReader reader;
                try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                    writer.addDocument(List.of(new StringField("keyword", "value" + i, Field.Store.NO)));
                    reader = writer.getReader();
                }
                toClose.add(reader);
                toClose.add(mapperService);
                toClose.add(dir);
                contexts.add(mapperHelper.createSearchExecutionContext(mapperService, newSearcher(reader)));
            }

            final SearchStats stats = SearchContextStats.from(contexts);
            final FieldAttribute.FieldName dateFieldName = new FieldAttribute.FieldName("date");
            assertNull(stats.min(dateFieldName));
            assertNull(stats.max(dateFieldName));
            final Rounding.Prepared prepared = new Rounding.Builder(TimeValue.timeValueMinutes(30)).timeZone(ZoneId.of("Europe/Rome"))
                .build()
                .prepare(0L, 0L);
            assertNotNull(prepared);
        } finally {
            IOUtils.close(toClose);
        }
    }

    public void testDocValuesSkipperMinMaxDoesNotReturnSentinelValues() throws IOException {
        final List<SearchExecutionContext> contexts = new ArrayList<>();
        final List<Closeable> toClose = new ArrayList<>();

        try {
            for (int i = 0; i < randomIntBetween(5, 10); i++) {
                final MapperService mapperService = createMapperService(
                    Settings.builder().put("index.mode", "time_series").put("index.routing_path", "uid").build(),
                    """
                        { "doc": { "properties": {
                            "@timestamp": { "type": "date" },
                            "uid": { "type": "keyword", "time_series_dimension": true }
                        }}}"""
                );
                assertTrue(((DateFieldType) mapperService.fieldType("@timestamp")).hasDocValuesSkipper());
                final Directory dir = newDirectory();
                final IndexReader reader;
                try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                    writer.addDocument(List.of(new StringField("uid", "id" + i, Field.Store.NO)));
                    reader = writer.getReader();
                }
                toClose.add(reader);
                toClose.add(mapperService);
                toClose.add(dir);
                contexts.add(createSearchExecutionContext(mapperService, newSearcher(reader)));
            }

            final SearchStats stats = SearchContextStats.from(contexts);
            final FieldAttribute.FieldName timestampFieldName = new FieldAttribute.FieldName("@timestamp");
            assertNull(stats.min(timestampFieldName));
            assertNull(stats.max(timestampFieldName));
            final Rounding.Prepared prepared = new Rounding.Builder(TimeValue.timeValueMinutes(30)).timeZone(ZoneId.of("Europe/Rome"))
                .build()
                .prepare(0L, 0L);
            assertNotNull(prepared);
        } finally {
            IOUtils.close(toClose);
        }
    }

    /**
     * Verifies that {@code isSingleValue} correctly detects multi-valued keyword fields even when
     * the number of unique terms equals the number of documents — a case where the old heuristic
     * ({@code terms.size() == terms.getDocCount()}) produced a false positive.
     * <p>
     * Given doc1=["A","B"] and doc2=["A"]:
     * <ul>
     *   <li>{@code terms.size()} = 2 (unique terms: A, B)</li>
     *   <li>{@code terms.getDocCount()} = 2 (docs with the field)</li>
     *   <li>{@code terms.getSumDocFreq()} = 3 (docFreq("A")=2 + docFreq("B")=1)</li>
     * </ul>
     * The old check ({@code size == docCount}) would return {@code true} (single-valued) — wrong.
     * The new check ({@code sumDocFreq == docCount}) returns {@code false} (multi-valued) — correct.
     * <p>
     * When this false positive is visible in a scenario, {@code PushStatsToSource} pushes {@code COUNT(keyword_field)} to Lucene
     * as a document count ({@code EsStatsQueryExec}), yielding 2 instead of 3.
     */
    public void testKeywordMultiValueDetection() throws IOException {
        final MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
        final MapperService mapperService = mapperHelper.createMapperService("""
            { "doc": { "properties": { "kw": { "type": "keyword" } } } }""");

        final Directory dir = newDirectory();
        final IndexReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(new StringField("kw", "A", Field.Store.NO), new StringField("kw", "B", Field.Store.NO)));
            writer.addDocument(List.of(new StringField("kw", "A", Field.Store.NO)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = ((DirectoryReader) reader).leaves().get(0).reader();
            Terms terms = leafReader.terms("kw");
            assertNotNull(terms);

            assertEquals(2, terms.size());
            assertEquals(2, terms.getDocCount());
            assertEquals(3, terms.getSumDocFreq());

            SearchExecutionContext ctx = mapperHelper.createSearchExecutionContext(mapperService, newSearcher(reader));
            SearchStats stats = SearchContextStats.from(List.of(ctx));
            assertFalse(
                "keyword field with MVs must not be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("kw"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    public void testDocValuesOnlyKeywordIsNotDetectedAsSingleValued() throws IOException {
        final MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
        final MapperService mapperService = mapperHelper.createMapperService("""
            { "doc": { "properties": { "kw": { "type": "keyword", "index": false } } } }""");

        final Directory dir = newDirectory();
        final IndexReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(
                List.of(new SortedSetDocValuesField("kw", new BytesRef("A")), new SortedSetDocValuesField("kw", new BytesRef("B")))
            );
            writer.addDocument(List.of(new SortedSetDocValuesField("kw", new BytesRef("C"))));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = ((DirectoryReader) reader).leaves().get(0).reader();
            assertNull(leafReader.terms("kw"));

            SearchExecutionContext ctx = mapperHelper.createSearchExecutionContext(mapperService, newSearcher(reader));
            SearchStats stats = SearchContextStats.from(List.of(ctx));
            assertFalse(
                "keyword field without terms must not be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("kw"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Counterpart to {@link #testDocValuesOnlyKeywordIsNotDetectedAsSingleValued}: a keyword field
     * with {@code index: false} and no {@code USE_DOC_VALUES_SKIPPER} where <em>every</em> document
     * has exactly one value must still NOT be reported as single-valued. Without a skipper or a
     * terms index there is no way to confirm single-valuedness, so the code conservatively returns
     * {@code false}.
     */
    public void testDocValuesOnlySingleValuedKeywordIsNotDetectedAsSingleValued() throws IOException {
        final MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
        final MapperService mapperService = mapperHelper.createMapperService("""
            { "doc": { "properties": { "kw": { "type": "keyword", "index": false } } } }""");

        final Directory dir = newDirectory();
        final IndexReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(new SortedSetDocValuesField("kw", new BytesRef("A"))));
            writer.addDocument(List.of(new SortedSetDocValuesField("kw", new BytesRef("B"))));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = ((DirectoryReader) reader).leaves().get(0).reader();
            assertNull("index:false keyword without skipper must have no terms", leafReader.terms("kw"));
            assertNull("index:false keyword without skipper must have no DocValuesSkipper", leafReader.getDocValuesSkipper("kw"));

            SearchExecutionContext ctx = mapperHelper.createSearchExecutionContext(mapperService, newSearcher(reader));
            SearchStats stats = SearchContextStats.from(List.of(ctx));
            assertFalse(
                "keyword field without terms or skipper must not be reported as single-valued even when all docs have one value",
                stats.isSingleValue(new FieldAttribute.FieldName("kw"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Verifies that a multi-valued numeric field without a points index or a doc-values skipper
     * ({@code index: false} in standard mode without {@code use_doc_values_skipper}) is never
     * reported as single-valued. Without the fix, {@code getPointValues()} returning {@code null}
     * was misread as "field absent → single-valued", causing {@code PushStatsToSource} to rewrite
     * {@code COUNT(n)} to a doc-count exists query — returning 2 instead of 3.
     */
    public void testDocValuesOnlyNumericIsNotDetectedAsSingleValued() throws IOException {
        final MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
        // index:false in standard mode without USE_DOC_VALUES_SKIPPER → IndexType.points(false,true)
        // → neither hasPoints() nor hasDocValuesSkipper() → tester stays null → return false
        final MapperService mapperService = mapperHelper.createMapperService("""
            { "doc": { "properties": { "n": { "type": "long", "index": false } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(new SortedNumericDocValuesField("n", 1L), new SortedNumericDocValuesField("n", 2L)));
            writer.addDocument(List.of(new SortedNumericDocValuesField("n", 3L)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            assertNull("index:false long must have no points index", leafReader.getPointValues("n"));

            SearchExecutionContext ctx = mapperHelper.createSearchExecutionContext(mapperService, newSearcher(reader));
            SearchStats stats = SearchContextStats.from(List.of(ctx));
            assertFalse(
                "numeric field without points or skipper index must not be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("n"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Same as {@link #testDocValuesOnlyNumericIsNotDetectedAsSingleValued()} but for a date field,
     * covering the {@code DateFieldType} half of the branch.
     */
    public void testDocValuesOnlyDateIsNotDetectedAsSingleValued() throws IOException {
        final MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
        final MapperService mapperService = mapperHelper.createMapperService("""
            { "doc": { "properties": { "d": { "type": "date", "index": false } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(new SortedNumericDocValuesField("d", 1000L), new SortedNumericDocValuesField("d", 2000L)));
            writer.addDocument(List.of(new SortedNumericDocValuesField("d", 3000L)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            assertNull("index:false date must have no points index", leafReader.getPointValues("d"));

            SearchExecutionContext ctx = mapperHelper.createSearchExecutionContext(mapperService, newSearcher(reader));
            SearchStats stats = SearchContextStats.from(List.of(ctx));
            assertFalse(
                "date field without points or skipper index must not be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("d"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Verifies that a truly single-valued numeric field backed by a doc-values skipper (as in
     * columnar or {@code use_doc_values_skipper} mode) is correctly detected as single-valued.
     * <p>
     * The codec records {@code globalMaxValueCount = 1} at flush time; {@code maxValueCount()}
     * returning {@code 1} lets {@code isSingleValueLeaf} return {@code true}, enabling
     * {@code PushStatsToSource} to push {@code COUNT(n)} down to an exists-doc-count query for an
     * exact result.
     */
    public void testSkipperNumericSingleValuedIsDetectedAsSingleValued() throws IOException {
        final Settings settings = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();
        final MapperService mapperService = createMapperService(settings, """
            { "doc": { "properties": { "n": { "type": "long", "index": false } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            // indexedField() sets DocValuesSkipIndexType.RANGE, causing the codec to write a real
            // DocValuesSkipper that persists globalMaxValueCount per segment.
            writer.addDocument(List.of(SortedNumericDocValuesField.indexedField("n", 1L)));
            writer.addDocument(List.of(SortedNumericDocValuesField.indexedField("n", 3L)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            DocValuesSkipper skipper = leafReader.getDocValuesSkipper("n");
            assertNotNull("indexedField() must produce a DocValuesSkipper", skipper);
            assertEquals("every doc has exactly one value, so maxValueCount must be 1", 1, skipper.maxValueCount());

            SearchStats stats = SearchContextStats.from(List.of(createSearchExecutionContext(mapperService, newSearcher(reader))));
            assertTrue(
                "single-valued skipper numeric field must be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("n"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Verifies that a multi-valued numeric field backed by a doc-values skipper is correctly
     * rejected: {@code maxValueCount() > 1} means at least one document has multiple values, so
     * {@code COUNT(n)} must not be pushed down to a doc-count exists query.
     */
    public void testSkipperNumericMultiValuedIsNotDetectedAsSingleValued() throws IOException {
        final Settings settings = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();
        final MapperService mapperService = createMapperService(settings, """
            { "doc": { "properties": { "n": { "type": "long", "index": false } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(
                List.of(SortedNumericDocValuesField.indexedField("n", 1L), SortedNumericDocValuesField.indexedField("n", 2L))
            );
            writer.addDocument(List.of(SortedNumericDocValuesField.indexedField("n", 3L)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            DocValuesSkipper skipper = leafReader.getDocValuesSkipper("n");
            assertNotNull("indexedField() must produce a DocValuesSkipper", skipper);
            assertTrue("one doc has 2 values, so maxValueCount must be > 1", skipper.maxValueCount() > 1);

            SearchStats stats = SearchContextStats.from(List.of(createSearchExecutionContext(mapperService, newSearcher(reader))));
            assertFalse(
                "multi-valued skipper numeric field must not be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("n"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Date-field counterpart of {@link #testSkipperNumericSingleValuedIsDetectedAsSingleValued}:
     * a truly single-valued date field backed by a doc-values skipper must be reported as
     * single-valued so that {@code COUNT(d)} can be pushed down to an exists-doc-count query.
     */
    public void testSkipperDateSingleValuedIsDetectedAsSingleValued() throws IOException {
        final Settings settings = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();
        final MapperService mapperService = createMapperService(settings, """
            { "doc": { "properties": { "d": { "type": "date", "index": false } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(SortedNumericDocValuesField.indexedField("d", 1000L)));
            writer.addDocument(List.of(SortedNumericDocValuesField.indexedField("d", 2000L)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            DocValuesSkipper skipper = leafReader.getDocValuesSkipper("d");
            assertNotNull("indexedField() must produce a DocValuesSkipper", skipper);
            assertEquals("every doc has exactly one value, so maxValueCount must be 1", 1, skipper.maxValueCount());

            SearchStats stats = SearchContextStats.from(List.of(createSearchExecutionContext(mapperService, newSearcher(reader))));
            assertTrue(
                "single-valued skipper date field must be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("d"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Date-field counterpart of {@link #testSkipperNumericMultiValuedIsNotDetectedAsSingleValued}:
     * a multi-valued date field backed by a doc-values skipper must not be reported as single-valued,
     * so {@code COUNT(d)} is not incorrectly pushed down to a doc-count exists query.
     */
    public void testSkipperDateMultiValuedIsNotDetectedAsSingleValued() throws IOException {
        final Settings settings = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();
        final MapperService mapperService = createMapperService(settings, """
            { "doc": { "properties": { "d": { "type": "date", "index": false } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(
                List.of(SortedNumericDocValuesField.indexedField("d", 1000L), SortedNumericDocValuesField.indexedField("d", 2000L))
            );
            writer.addDocument(List.of(SortedNumericDocValuesField.indexedField("d", 3000L)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            DocValuesSkipper skipper = leafReader.getDocValuesSkipper("d");
            assertNotNull("indexedField() must produce a DocValuesSkipper", skipper);
            assertTrue("one doc has 2 values, so maxValueCount must be > 1", skipper.maxValueCount() > 1);

            SearchStats stats = SearchContextStats.from(List.of(createSearchExecutionContext(mapperService, newSearcher(reader))));
            assertFalse(
                "multi-valued skipper date field must not be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("d"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * An alias to a multi-valued date field backed by a doc-values skipper must not be reported as single-valued either.
     * Lucene only knows the concrete field, so reading the skipper under the alias name finds nothing, and a missing skipper
     * must not be mistaken for proof that the field is single-valued: {@code ROUND_TO} pushdown into the block loader relies on
     * this and the loader reads the concrete field.
     */
    public void testSkipperDateMultiValuedAliasIsNotDetectedAsSingleValued() throws IOException {
        final Settings settings = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();
        final MapperService mapperService = createMapperService(settings, """
            { "doc": { "properties": {
                "d": { "type": "date", "index": false },
                "d_alias": { "type": "alias", "path": "d" }
            } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(
                List.of(SortedNumericDocValuesField.indexedField("d", 1000L), SortedNumericDocValuesField.indexedField("d", 2000L))
            );
            writer.addDocument(List.of(SortedNumericDocValuesField.indexedField("d", 3000L)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            DocValuesSkipper skipper = leafReader.getDocValuesSkipper("d");
            assertNotNull("indexedField() must produce a DocValuesSkipper", skipper);
            assertTrue("one doc has 2 values, so maxValueCount must be > 1", skipper.maxValueCount() > 1);

            SearchStats stats = SearchContextStats.from(List.of(createSearchExecutionContext(mapperService, newSearcher(reader))));
            assertFalse(
                "the concrete multi-valued skipper date field must not be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("d"))
            );
            assertFalse(
                "an alias to a multi-valued skipper date field must not be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("d_alias"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Keyword-field counterpart of {@link #testSkipperNumericSingleValuedIsDetectedAsSingleValued}:
     * a truly single-valued keyword field backed by a doc-values skipper must be reported as
     * single-valued so that {@code COUNT(kw)} can be pushed down to an exists-doc-count query.
     */
    public void testSkipperKeywordSingleValuedIsDetectedAsSingleValued() throws IOException {
        final Settings settings = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();
        final MapperService mapperService = createMapperService(settings, """
            { "doc": { "properties": { "kw": { "type": "keyword", "index": false } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(SortedSetDocValuesField.indexedField("kw", new BytesRef("A"))));
            writer.addDocument(List.of(SortedSetDocValuesField.indexedField("kw", new BytesRef("B"))));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            DocValuesSkipper skipper = leafReader.getDocValuesSkipper("kw");
            assertNotNull("indexedField() must produce a DocValuesSkipper", skipper);
            assertEquals("every doc has exactly one value, so maxValueCount must be 1", 1, skipper.maxValueCount());

            SearchStats stats = SearchContextStats.from(List.of(createSearchExecutionContext(mapperService, newSearcher(reader))));
            assertTrue(
                "single-valued skipper keyword field must be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("kw"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Verifies that when a keyword field is present in only some segments (absent in others), the
     * null skipper for the empty segments is correctly treated as "no values — not multi-valued",
     * and {@code isSingleValue} still returns {@code true} as long as every segment that <em>does</em>
     * have data is single-valued.
     * <p>
     * The existing {@link #testSkipperKeywordSingleValuedIsDetectedAsSingleValued} always calls
     * {@code forceMerge(1)}, so the per-leaf tester's {@code skipper == null} branch is never
     * exercised for keywords. This test keeps two segments: one with keyword data and one without.
     */
    public void testSkipperKeywordSingleValuedWithAbsentSegmentIsDetectedAsSingleValued() throws IOException {
        final Settings settings = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();
        final MapperService mapperService = createMapperService(settings, """
            { "doc": { "properties": { "kw": { "type": "keyword", "index": false } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (
            RandomIndexWriter writer = new RandomIndexWriter(random(), dir, newIndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))
        ) {
            // Segment 1: single-valued keyword documents → skipper reports maxValueCount == 1.
            writer.addDocument(List.of(SortedSetDocValuesField.indexedField("kw", new BytesRef("A"))));
            writer.addDocument(List.of(SortedSetDocValuesField.indexedField("kw", new BytesRef("B"))));
            writer.commit();
            // Segment 2: a document with no keyword field → getDocValuesSkipper("kw") returns null.
            writer.addDocument(List.of());
            reader = writer.getReader();
        }

        try {
            assertEquals("must have exactly two leaf segments", 2, reader.leaves().size());
            LeafReader seg1 = reader.leaves().get(0).reader();
            LeafReader seg2 = reader.leaves().get(1).reader();
            assertNotNull("segment 1 must have a DocValuesSkipper for 'kw'", seg1.getDocValuesSkipper("kw"));
            assertNull("segment 2 must have no DocValuesSkipper for 'kw' (field absent)", seg2.getDocValuesSkipper("kw"));

            SearchStats stats = SearchContextStats.from(List.of(createSearchExecutionContext(mapperService, newSearcher(reader))));
            assertTrue(
                "single-valued keyword field absent in some segments must still be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("kw"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Keyword-field counterpart of {@link #testSkipperNumericMultiValuedIsNotDetectedAsSingleValued}:
     * a multi-valued keyword field backed by a doc-values skipper must not be reported as single-valued,
     * so {@code COUNT(kw)} is not incorrectly pushed down to a doc-count exists query.
     */
    public void testSkipperKeywordMultiValuedIsNotDetectedAsSingleValued() throws IOException {
        final Settings settings = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();
        final MapperService mapperService = createMapperService(settings, """
            { "doc": { "properties": { "kw": { "type": "keyword", "index": false } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(
                List.of(
                    SortedSetDocValuesField.indexedField("kw", new BytesRef("A")),
                    SortedSetDocValuesField.indexedField("kw", new BytesRef("B"))
                )
            );
            writer.addDocument(List.of(SortedSetDocValuesField.indexedField("kw", new BytesRef("C"))));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            DocValuesSkipper skipper = leafReader.getDocValuesSkipper("kw");
            assertNotNull("indexedField() must produce a DocValuesSkipper", skipper);
            assertTrue("one doc has 2 values, so maxValueCount must be > 1", skipper.maxValueCount() > 1);

            SearchStats stats = SearchContextStats.from(List.of(createSearchExecutionContext(mapperService, newSearcher(reader))));
            assertFalse(
                "multi-valued skipper keyword field must not be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("kw"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Verifies the {@code hasTerms()} detection path for keyword fields: a standard keyword field
     * with {@code index: true} (the default) is detected as single-valued via the inverted-index
     * check ({@code sumDocFreq == docCount}). All two new skipper-based keyword tests use
     * {@code index: false}, so the terms branch was previously untested.
     * <p>
     * Note that with {@code USE_DOC_VALUES_SKIPPER} disabled, the mapper uses
     * {@code FIELD_TYPE} (index options set, no skip index), so {@code IndexType} reports
     * {@code hasTerms=true} and {@code hasDocValuesSkipper=false} — the skipper branch in
     * {@code isSingleValueLeaf} is not reachable for this field type.
     */
    public void testIndexedKeywordSingleValuedIsDetectedAsSingleValued() throws IOException {
        final MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
        final MapperService mapperService = mapperHelper.createMapperService("""
            { "doc": { "properties": { "kw": { "type": "keyword" } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(new StringField("kw", "A", Field.Store.NO), new SortedSetDocValuesField("kw", new BytesRef("A"))));
            writer.addDocument(List.of(new StringField("kw", "B", Field.Store.NO), new SortedSetDocValuesField("kw", new BytesRef("B"))));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            Terms terms = leafReader.terms("kw");
            assertNotNull("indexed keyword must have a terms index", terms);
            assertEquals("every doc has one value, so sumDocFreq must equal docCount", terms.getSumDocFreq(), terms.getDocCount());

            SearchExecutionContext ctx = mapperHelper.createSearchExecutionContext(mapperService, newSearcher(reader));
            SearchStats stats = SearchContextStats.from(List.of(ctx));
            assertTrue(
                "single-valued indexed keyword field must be reported as single-valued via the terms check",
                stats.isSingleValue(new FieldAttribute.FieldName("kw"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * Reproduces the mixed-index-mapping bug reported in review: when a query spans two indices
     * where the same field has different storage characteristics — points in one, doc-values skipper
     * in the other — {@code isSingleValue} picks the {@code MappedFieldType} from the first mapped
     * context (points) and applies its tester to <em>all</em> leaf readers via {@code doWithContexts}.
     * For the skipper-backed leaves, {@code getPointValues(name)} returns {@code null}, which the
     * points tester misreads as "field absent → single-valued". The result is a false positive even
     * though the skipper-backed index contains multi-valued documents.
     */
    public void testMixedIndexMappingPointsVsSkipperIsNotFalselyDetectedAsSingleValued() throws IOException {
        final MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
        final List<SearchExecutionContext> contexts = new ArrayList<>();
        final List<Closeable> toClose = new ArrayList<>();

        try {
            // Index A: standard long with a points index (hasPoints=true, hasDocValuesSkipper=false).
            // Placed first so its MappedFieldType is picked by the contexts loop.
            final MapperService mapperServiceA = mapperHelper.createMapperService("""
                { "doc": { "properties": { "n": { "type": "long" } } } }""");
            final Directory dirA = newDirectory();
            final IndexReader readerA;
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dirA)) {
                writer.addDocument(List.of(new LongField("n", 1L, Field.Store.NO)));
                writer.forceMerge(1);
                readerA = writer.getReader();
            }
            toClose.add(readerA);
            toClose.add(mapperServiceA);
            toClose.add(dirA);
            contexts.add(mapperHelper.createSearchExecutionContext(mapperServiceA, newSearcher(readerA)));

            // Index B: long field backed by a doc-values skipper (index:false + USE_DOC_VALUES_SKIPPER),
            // with at least one multi-valued document.
            final Settings settings = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();
            final MapperService mapperServiceB = createMapperService(settings, """
                { "doc": { "properties": { "n": { "type": "long", "index": false } } } }""");
            final Directory dirB = newDirectory();
            final IndexReader readerB;
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dirB)) {
                writer.addDocument(
                    List.of(SortedNumericDocValuesField.indexedField("n", 1L), SortedNumericDocValuesField.indexedField("n", 2L))
                );
                writer.addDocument(List.of(SortedNumericDocValuesField.indexedField("n", 3L)));
                writer.forceMerge(1);
                readerB = writer.getReader();
            }
            toClose.add(readerB);
            toClose.add(mapperServiceB);
            toClose.add(dirB);
            contexts.add(createSearchExecutionContext(mapperServiceB, newSearcher(readerB)));

            // Confirm the structural premise: index B has a skipper but no points for "n".
            LeafReader leafB = ((DirectoryReader) readerB).leaves().get(0).reader();
            assertNotNull("index B must have a DocValuesSkipper for 'n'", leafB.getDocValuesSkipper("n"));
            assertNull("index B must have no PointValues for 'n'", leafB.getPointValues("n"));

            final SearchStats stats = SearchContextStats.from(contexts);
            assertFalse(
                "'n' is multi-valued in index B — must not be reported as single-valued across mixed-mapping indices",
                stats.isSingleValue(new FieldAttribute.FieldName("n"))
            );
        } finally {
            IOUtils.close(toClose);
        }
    }

    /**
     * Nested subfields are in the mapping but {@code IndexResolver} applies {@code -nested}
     * on the field-caps request. Stats must treat them as absent so {@code exists}/{@code count}
     * match extraction.
     * If ES|QL later supports nested fields, these expectations will need updating.
     */
    public void testNestedSubfieldIsNotExtractable() throws IOException {
        final List<Closeable> toClose = new ArrayList<>();
        try {
            final MapperService nestedMapper = createMapperService("""
                { "doc": { "properties": {
                    "id": { "type": "keyword" },
                    "item": { "type": "nested", "properties": { "value": { "type": "integer" } } }
                }}}""");
            final Directory nestedDir = newDirectory();
            final IndexReader nestedReader;
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), nestedDir)) {
                writer.addDocument(List.of(new StringField("id", "nested", Field.Store.NO)));
                nestedReader = writer.getReader();
            }
            toClose.add(nestedReader);
            toClose.add(nestedMapper);
            toClose.add(nestedDir);
            SearchExecutionContext nestedContext = createSearchExecutionContext(nestedMapper, newSearcher(nestedReader));
            assertTrue("nested subfield is present in the mapping", nestedContext.isMappedField("item.value"));
            assertNotNull(nestedContext.nestedLookup().getNestedParent("item.value"));

            SearchStats nestedOnly = SearchContextStats.from(List.of(nestedContext));
            FieldAttribute.FieldName field = new FieldAttribute.FieldName("item.value");
            assertFalse("nested-only shard: field caps hides the field, so exists is false", nestedOnly.exists(field));
            assertEquals(0L, nestedOnly.count(field));

            final MapperService objectMapper = createMapperService("""
                { "doc": { "properties": {
                    "id": { "type": "keyword" },
                    "item": { "properties": { "value": { "type": "long" } } }
                }}}""");
            final Directory objectDir = newDirectory();
            final IndexReader objectReader;
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), objectDir)) {
                writer.addDocument(List.of(new LongField("item.value", 7L, Field.Store.NO), new StringField("id", "obj", Field.Store.NO)));
                objectReader = writer.getReader();
            }
            toClose.add(objectReader);
            toClose.add(objectMapper);
            toClose.add(objectDir);
            SearchExecutionContext objectContext = createSearchExecutionContext(objectMapper, newSearcher(objectReader));

            SearchStats mixed = SearchContextStats.from(List.of(nestedContext, objectContext));
            assertTrue("object shard maps the field, so exists is true across mixed shards", mixed.exists(field));
            assertEquals("count must ignore the nested shard", 1L, mixed.count(field));
        } finally {
            IOUtils.close(toClose);
        }
    }

    public void testRuntimeFieldNamedUnderANestedFieldIsExtractable() throws IOException {
        final MapperService mapper = createMapperService("""
            { "doc": {
                "runtime": { "item.calc": { "type": "long" } },
                "properties": {
                    "id": { "type": "keyword" },
                    "item": { "type": "nested", "properties": { "value": { "type": "integer" } } }
                }
            }}""");
        final Directory dir = newDirectory();
        final IndexReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(new StringField("id", "a", Field.Store.NO)));
            reader = writer.getReader();
        }
        try {
            SearchExecutionContext context = createSearchExecutionContext(mapper, newSearcher(reader));
            assertThat(SearchContextStats.isExtractableMappedField(context, "item.calc"), is(true));
            assertThat(SearchContextStats.isExtractableMappedField(context, "item.value"), is(false));
            assertThat(SearchContextStats.from(List.of(context)).exists(new FieldAttribute.FieldName("item.calc")), is(true));
        } finally {
            IOUtils.close(reader, mapper, dir);
        }
    }

    /**
     * A single-valued numeric field with a point index must be reported as single-valued via the
     * {@code PointValues.size() == PointValues.getDocCount()} check. Covers the points branch of
     * {@code isSingleValueLeaf}, as opposed to the doc-values-skipper branch.
     */
    public void testPointIndexedSingleValuedNumericIsDetectedAsSingleValued() throws IOException {
        final MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
        final MapperService mapperService = mapperHelper.createMapperService("""
            { "doc": { "properties": { "lng": { "type": "long" } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(new LongField("lng", 1, Field.Store.NO)));
            writer.addDocument(List.of(new LongField("lng", 2, Field.Store.NO)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            PointValues points = leafReader.getPointValues("lng");
            assertNotNull(points);
            assertEquals(2, points.size());
            assertEquals(2, points.getDocCount());

            SearchExecutionContext ctx = mapperHelper.createSearchExecutionContext(mapperService, newSearcher(reader));
            SearchStats stats = SearchContextStats.from(List.of(ctx));
            assertTrue(
                "single-valued numeric field with a point index must be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("lng"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * A multi-valued numeric field with a point index must be reported as multi-valued via the
     * {@code PointValues.size() == PointValues.getDocCount()} check.
     */
    public void testPointIndexedMultiValuedNumericIsDetectedAsMultiValued() throws IOException {
        final MapperServiceTestCase mapperHelper = new MapperServiceTestCase() {};
        final MapperService mapperService = mapperHelper.createMapperService("""
            { "doc": { "properties": { "lng": { "type": "long" } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(new LongField("lng", 1, Field.Store.NO), new LongField("lng", 2, Field.Store.NO)));
            writer.addDocument(List.of(new LongField("lng", 3, Field.Store.NO)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            LeafReader leafReader = reader.leaves().get(0).reader();
            PointValues points = leafReader.getPointValues("lng");
            assertNotNull(points);
            assertEquals(3, points.size());
            assertEquals(2, points.getDocCount());

            SearchExecutionContext ctx = mapperHelper.createSearchExecutionContext(mapperService, newSearcher(reader));
            SearchStats stats = SearchContextStats.from(List.of(ctx));
            assertFalse(
                "multi-valued numeric field must not be reported as single-valued",
                stats.isSingleValue(new FieldAttribute.FieldName("lng"))
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    public void testFieldWithoutValuesIsSingleValued() throws IOException {
        final MapperService mapperService = createMapperService("""
            { "doc": { "properties": { "n": { "type": "long" }, "k": { "type": "keyword" } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(new StringField("k", "a", Field.Store.NO)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            assertNull(reader.leaves().get(0).reader().getPointValues("n"));
            final SearchStats stats = SearchContextStats.from(List.of(createSearchExecutionContext(mapperService, newSearcher(reader))));
            assertTrue(stats.isSingleValue(new FieldAttribute.FieldName("missing")));
            assertTrue(stats.isSingleValue(new FieldAttribute.FieldName("n")));
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    public void testFieldMappedInSomeShardsSingleValued() throws IOException {
        final MapperService mappedService = createMapperService("""
            { "doc": { "properties": { "n": { "type": "long" } } } }""");
        final MapperService unmappedService = createMapperService("""
            { "doc": { "properties": { "other": { "type": "long" } } } }""");

        final Directory mappedDir = newDirectory();
        final Directory unmappedDir = newDirectory();
        final DirectoryReader mappedReader;
        final DirectoryReader unmappedReader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), mappedDir)) {
            writer.addDocument(List.of(new LongField("n", 1L, Field.Store.NO)));
            writer.addDocument(List.of(new LongField("n", 2L, Field.Store.NO)));
            writer.forceMerge(1);
            mappedReader = writer.getReader();
        }
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), unmappedDir)) {
            writer.addDocument(List.of(new LongField("other", 1L, Field.Store.NO)));
            writer.forceMerge(1);
            unmappedReader = writer.getReader();
        }

        try {
            final SearchStats stats = SearchContextStats.from(
                List.of(
                    createSearchExecutionContext(mappedService, newSearcher(mappedReader)),
                    createSearchExecutionContext(unmappedService, newSearcher(unmappedReader))
                )
            );
            assertTrue(stats.isSingleValue(new FieldAttribute.FieldName("n")));
        } finally {
            IOUtils.close(mappedReader, unmappedReader, mappedService, unmappedService, mappedDir, unmappedDir);
        }
    }

    public void testFieldMappedInSomeShardsMultiValued() throws IOException {
        final MapperService mappedService = createMapperService("""
            { "doc": { "properties": { "n": { "type": "long" } } } }""");
        final MapperService unmappedService = createMapperService("""
            { "doc": { "properties": { "other": { "type": "long" } } } }""");

        final Directory mappedDir = newDirectory();
        final Directory unmappedDir = newDirectory();
        final DirectoryReader mappedReader;
        final DirectoryReader unmappedReader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), mappedDir)) {
            writer.addDocument(List.of(new LongField("n", 1L, Field.Store.NO), new LongField("n", 2L, Field.Store.NO)));
            writer.forceMerge(1);
            mappedReader = writer.getReader();
        }
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), unmappedDir)) {
            writer.addDocument(List.of(new LongField("other", 1L, Field.Store.NO)));
            writer.forceMerge(1);
            unmappedReader = writer.getReader();
        }

        try {
            final SearchStats stats = SearchContextStats.from(
                List.of(
                    createSearchExecutionContext(mappedService, newSearcher(mappedReader)),
                    createSearchExecutionContext(unmappedService, newSearcher(unmappedReader))
                )
            );
            assertFalse(stats.isSingleValue(new FieldAttribute.FieldName("n")));
        } finally {
            IOUtils.close(mappedReader, unmappedReader, mappedService, unmappedService, mappedDir, unmappedDir);
        }
    }

    /**
     * {@code isSingleValue} is decided once for all shards of a node: a single multivalued shard makes the field
     * report as multivalued, regardless of whether it is searched before or after the single-valued shards. Callers such as
     * the {@code ROUND_TO} block loader pushdown rely on this to take the same code path on every shard of the node.
     */
    public void testFieldMultiValuedInOneOfSeveralShardsIsNotSingleValued() throws IOException {
        final MapperService singleValuedService = createMapperService("""
            { "doc": { "properties": { "n": { "type": "long" } } } }""");
        final MapperService multiValuedService = createMapperService("""
            { "doc": { "properties": { "n": { "type": "long" } } } }""");

        final Directory singleValuedDir = newDirectory();
        final Directory multiValuedDir = newDirectory();
        final DirectoryReader singleValuedReader;
        final DirectoryReader multiValuedReader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), singleValuedDir)) {
            writer.addDocument(List.of(new LongField("n", 1L, Field.Store.NO)));
            writer.addDocument(List.of(new LongField("n", 2L, Field.Store.NO)));
            writer.forceMerge(1);
            singleValuedReader = writer.getReader();
        }
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), multiValuedDir)) {
            writer.addDocument(List.of(new LongField("n", 1L, Field.Store.NO), new LongField("n", 2L, Field.Store.NO)));
            writer.forceMerge(1);
            multiValuedReader = writer.getReader();
        }

        try {
            final SearchExecutionContext singleValued = createSearchExecutionContext(singleValuedService, newSearcher(singleValuedReader));
            final SearchExecutionContext multiValued = createSearchExecutionContext(multiValuedService, newSearcher(multiValuedReader));
            final FieldAttribute.FieldName field = new FieldAttribute.FieldName("n");

            assertTrue(
                "sanity check: the single-valued shard alone is single-valued",
                SearchContextStats.from(List.of(singleValued)).isSingleValue(field)
            );
            assertFalse("the multivalued shard alone is multivalued", SearchContextStats.from(List.of(multiValued)).isSingleValue(field));
            assertFalse(
                "a multivalued shard searched after a single-valued shard makes the field multivalued",
                SearchContextStats.from(List.of(singleValued, multiValued)).isSingleValue(field)
            );
            assertFalse(
                "a multivalued shard searched before a single-valued shard makes the field multivalued",
                SearchContextStats.from(List.of(multiValued, singleValued)).isSingleValue(field)
            );
        } finally {
            IOUtils.close(singleValuedReader, multiValuedReader, singleValuedService, multiValuedService, singleValuedDir, multiValuedDir);
        }
    }

    public void testMinMaxFromMappedShard() throws IOException {
        final MapperService mappedService = createMapperService("""
            { "doc": { "properties": { "d": { "type": "date" } } } }""");
        final MapperService unmappedService = createMapperService("""
            { "doc": { "properties": { "other": { "type": "long" } } } }""");

        final long[] values = new long[randomIntBetween(2, 6)];
        for (int i = 0; i < values.length; i++) {
            values[i] = randomLongBetween(-10_000_000_000L, 10_000_000_000L);
        }

        final Directory mappedDir = newDirectory();
        final Directory unmappedDir = newDirectory();
        final DirectoryReader mappedReader;
        final DirectoryReader unmappedReader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), mappedDir)) {
            for (final long value : values) {
                writer.addDocument(List.of(new LongField("d", value, Field.Store.NO)));
            }
            writer.forceMerge(1);
            mappedReader = writer.getReader();
        }
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), unmappedDir)) {
            writer.addDocument(List.of(new LongField("other", 1L, Field.Store.NO)));
            writer.forceMerge(1);
            unmappedReader = writer.getReader();
        }

        try {
            final SearchStats stats = SearchContextStats.from(
                List.of(
                    createSearchExecutionContext(mappedService, newSearcher(mappedReader)),
                    createSearchExecutionContext(unmappedService, newSearcher(unmappedReader))
                )
            );
            final FieldAttribute.FieldName d = new FieldAttribute.FieldName("d");
            assertEquals(Arrays.stream(values).min().getAsLong(), stats.min(d));
            assertEquals(Arrays.stream(values).max().getAsLong(), stats.max(d));
        } finally {
            IOUtils.close(mappedReader, unmappedReader, mappedService, unmappedService, mappedDir, unmappedDir);
        }
    }

    public void testDocValuesOnlyNumericSingleValueNotProvable() throws IOException {
        final MapperService mapperService = createMapperService("""
            { "doc": { "properties": { "n": { "type": "long", "index": false } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(new SortedNumericDocValuesField("n", 1L)));
            writer.addDocument(List.of(new SortedNumericDocValuesField("n", 2L)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            final LeafReader leafReader = reader.leaves().get(0).reader();
            assertNull(leafReader.getPointValues("n"));
            assertNull(leafReader.getDocValuesSkipper("n"));
            final SearchStats stats = SearchContextStats.from(List.of(createSearchExecutionContext(mapperService, newSearcher(reader))));
            assertFalse(stats.isSingleValue(new FieldAttribute.FieldName("n")));
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    public void testMinMaxMixedPointsAndSkipper() throws IOException {
        final MapperService pointsService = createMapperService("""
            { "doc": { "properties": { "d": { "type": "date" } } } }""");
        final Settings skipperSettings = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();
        final MapperService skipperService = createMapperService(skipperSettings, """
            { "doc": { "properties": { "d": { "type": "date", "index": false } } } }""");

        final long[] pointsValues = new long[randomIntBetween(2, 6)];
        for (int i = 0; i < pointsValues.length; i++) {
            pointsValues[i] = randomLongBetween(-10_000_000_000L, 10_000_000_000L);
        }
        final long[] skipperValues = new long[randomIntBetween(2, 6)];
        for (int i = 0; i < skipperValues.length; i++) {
            skipperValues[i] = randomLongBetween(-10_000_000_000L, 10_000_000_000L);
        }

        final Directory pointsDir = newDirectory();
        final Directory skipperDir = newDirectory();
        final DirectoryReader pointsReader;
        final DirectoryReader skipperReader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), pointsDir)) {
            for (final long value : pointsValues) {
                writer.addDocument(List.of(new LongField("d", value, Field.Store.NO)));
            }
            writer.forceMerge(1);
            pointsReader = writer.getReader();
        }
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), skipperDir)) {
            for (final long value : skipperValues) {
                writer.addDocument(List.of(SortedNumericDocValuesField.indexedField("d", value)));
            }
            writer.forceMerge(1);
            skipperReader = writer.getReader();
        }

        try {
            final LeafReader pointsLeaf = pointsReader.leaves().get(0).reader();
            assertNotNull(pointsLeaf.getPointValues("d"));
            assertNull(pointsLeaf.getDocValuesSkipper("d"));
            final LeafReader skipperLeaf = skipperReader.leaves().get(0).reader();
            assertNull(skipperLeaf.getPointValues("d"));
            assertNotNull(skipperLeaf.getDocValuesSkipper("d"));

            final SearchStats stats = SearchContextStats.from(
                List.of(
                    createSearchExecutionContext(pointsService, newSearcher(pointsReader)),
                    createSearchExecutionContext(skipperService, newSearcher(skipperReader))
                )
            );
            final FieldAttribute.FieldName d = new FieldAttribute.FieldName("d");
            final long expectedMin = Math.min(
                Arrays.stream(pointsValues).min().getAsLong(),
                Arrays.stream(skipperValues).min().getAsLong()
            );
            final long expectedMax = Math.max(
                Arrays.stream(pointsValues).max().getAsLong(),
                Arrays.stream(skipperValues).max().getAsLong()
            );
            assertEquals(expectedMin, stats.min(d));
            assertEquals(expectedMax, stats.max(d));
        } finally {
            IOUtils.close(pointsReader, skipperReader, pointsService, skipperService, pointsDir, skipperDir);
        }
    }

    /** The types the exact bounds support, with the range their values come from. */
    private record ExactType(String name, DataType dataType, long lowest, long highest, boolean intPoints) {}

    private static final List<ExactType> EXACT_TYPES = List.of(
        new ExactType("date", DataType.DATETIME, -10_000_000_000L, 10_000_000_000L, false),
        new ExactType("date_nanos", DataType.DATE_NANOS, 0L, 10_000_000_000L, false),
        new ExactType("long", DataType.LONG, Long.MIN_VALUE, Long.MAX_VALUE, false),
        new ExactType("integer", DataType.INTEGER, Integer.MIN_VALUE, Integer.MAX_VALUE, true),
        new ExactType("short", DataType.INTEGER, Short.MIN_VALUE, Short.MAX_VALUE, true),
        new ExactType("byte", DataType.INTEGER, Byte.MIN_VALUE, Byte.MAX_VALUE, true)
    );

    private static final Settings SKIPPER_SETTINGS = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();

    private static final FieldAttribute.FieldName F = new FieldAttribute.FieldName("f");

    /** Documents of values, each document holding one or more of them. */
    private static List<List<Long>> randomDocuments(ExactType type) {
        List<List<Long>> docs = new ArrayList<>();
        for (int i = randomIntBetween(1, 30); i > 0; i--) {
            List<Long> values = new ArrayList<>();
            for (int v = randomIntBetween(1, 3); v > 0; v--) {
                values.add(randomLongBetween(type.lowest, type.highest));
            }
            docs.add(values);
        }
        return docs;
    }

    private static List<IndexableField> pointsDocument(ExactType type, List<Long> values) {
        List<IndexableField> fields = new ArrayList<>();
        for (long value : values) {
            fields.add(type.intPoints ? new IntField("f", (int) value, Field.Store.NO) : new LongField("f", value, Field.Store.NO));
        }
        return fields;
    }

    private static List<IndexableField> skipperDocument(List<Long> values) {
        List<IndexableField> fields = new ArrayList<>();
        for (long value : values) {
            fields.add(SortedNumericDocValuesField.indexedField("f", value));
        }
        return fields;
    }

    private static long min(List<List<Long>> docs) {
        return docs.stream().flatMap(List::stream).mapToLong(Long::longValue).min().getAsLong();
    }

    private static long max(List<List<Long>> docs) {
        return docs.stream().flatMap(List::stream).mapToLong(Long::longValue).max().getAsLong();
    }

    /** A shard holding the documents, in as many segments as the random writer makes of them. */
    private record Shard(MapperService mapperService, Directory dir, DirectoryReader reader) implements Closeable {
        SearchExecutionContext context(MapperServiceTestCase helper) throws IOException {
            return helper.createSearchExecutionContext(mapperService, newSearcher(reader));
        }

        @Override
        public void close() throws IOException {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    private Shard shard(Settings settings, String mapping, List<List<IndexableField>> docs, boolean deleteFirst) throws IOException {
        MapperService mapperService = createMapperService(settings, mapping);
        Directory dir = newDirectory();
        DirectoryReader reader;
        // no merge, so that a deleted document stays a deletion of its segment
        try (
            RandomIndexWriter writer = new RandomIndexWriter(random(), dir, newIndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))
        ) {
            for (int i = 0; i < docs.size(); i++) {
                List<IndexableField> withId = new ArrayList<>(docs.get(i));
                withId.add(new StringField("_id_for_delete", "x" + i, Field.Store.NO));
                writer.addDocument(withId);
            }
            if (deleteFirst) {
                writer.deleteDocuments(new Term("_id_for_delete", "x0"));
            }
            reader = writer.getReader();
        }
        return new Shard(mapperService, dir, reader);
    }

    /** Statistics as the node plans with them, over shards that apply no filter, so that the metadata answers are exact. */
    private static SearchStats exactStats(List<SearchExecutionContext> contexts) {
        return SearchContextStats.from(contexts, false);
    }

    private static String mapping(String type, boolean index) {
        return "{ \"doc\": { \"properties\": { \"f\": { \"type\": \"" + type + "\", \"index\": " + index + " } } } }";
    }

    public void testExactMinMaxFromPoints() throws IOException {
        for (ExactType type : EXACT_TYPES) {
            List<List<Long>> docs = randomDocuments(type);
            try (
                Shard shard = shard(
                    Settings.EMPTY,
                    mapping(type.name, true),
                    docs.stream().map(d -> pointsDocument(type, d)).toList(),
                    false
                )
            ) {
                SearchStats stats = exactStats(List.of(shard.context(this)));
                assertEquals(type.name, new SearchStats.ExactMinMax(true, min(docs), max(docs), type.dataType), stats.exactMinMax(F));
            }
        }
    }

    public void testExactMinMaxFromSkipper() throws IOException {
        for (ExactType type : EXACT_TYPES) {
            List<List<Long>> docs = randomDocuments(type);
            try (
                Shard shard = shard(SKIPPER_SETTINGS, mapping(type.name, false), docs.stream().map(d -> skipperDocument(d)).toList(), false)
            ) {
                assertNotNull(shard.reader.leaves().get(0).reader().getDocValuesSkipper("f"));
                SearchStats stats = exactStats(List.of(shard.context(this)));
                assertEquals(type.name, new SearchStats.ExactMinMax(true, min(docs), max(docs), type.dataType), stats.exactMinMax(F));
            }
        }
    }

    /** A segment with the field but no skipper gives no exact bounds and isn't known to be single-valued. */
    public void testNothingKnownWithoutTheSkipperOfTheMapping() throws IOException {
        List<List<IndexableField>> docs = List.of(
            List.of(new SortedNumericDocValuesField("f", 1), new SortedNumericDocValuesField("f", 2))
        );
        try (Shard shard = shard(SKIPPER_SETTINGS, mapping("long", false), docs, false)) {
            assertNull(shard.reader.leaves().get(0).reader().getDocValuesSkipper("f"));
            SearchStats stats = exactStats(List.of(shard.context(this)));
            assertFalse(stats.isSingleValue(F));
            assertNull(stats.exactMinMax(F));
        }
    }

    /** A field alias has no data of its own: its bounds are those of the field it points to, also in an object. */
    public void testExactMinMaxThroughFieldAlias() throws IOException {
        ExactType type = EXACT_TYPES.get(2);
        List<List<Long>> docs = randomDocuments(type);
        String mapping = """
            { "doc": { "properties": {
                "f": { "type": "long" },
                "f_alias": { "type": "alias", "path": "f" },
                "o": { "properties": { "f": { "type": "long" } } },
                "o_alias": { "type": "alias", "path": "o.f" }
            } } }""";
        List<List<IndexableField>> fields = new ArrayList<>();
        for (List<Long> values : docs) {
            List<IndexableField> doc = new ArrayList<>(pointsDocument(type, values));
            for (long value : values) {
                doc.add(new LongField("o.f", -value / 2, Field.Store.NO));
            }
            fields.add(doc);
        }
        try (Shard shard = shard(Settings.EMPTY, mapping, fields, false)) {
            SearchStats stats = exactStats(List.of(shard.context(this)));
            var expected = new SearchStats.ExactMinMax(true, min(docs), max(docs), DataType.LONG);
            assertEquals(expected, stats.exactMinMax(F));
            assertEquals(expected, stats.exactMinMax(new FieldAttribute.FieldName("f_alias")));
            long lowest = docs.stream().flatMap(List::stream).mapToLong(v -> -v / 2).min().getAsLong();
            long highest = docs.stream().flatMap(List::stream).mapToLong(v -> -v / 2).max().getAsLong();
            assertEquals(
                new SearchStats.ExactMinMax(true, lowest, highest, DataType.LONG),
                stats.exactMinMax(new FieldAttribute.FieldName("o.f"))
            );
            assertEquals(
                new SearchStats.ExactMinMax(true, lowest, highest, DataType.LONG),
                stats.exactMinMax(new FieldAttribute.FieldName("o_alias"))
            );
        }
    }

    public void testExactMinMaxThroughFieldAliasOfSkipperField() throws IOException {
        ExactType type = EXACT_TYPES.get(2);
        List<List<Long>> docs = randomDocuments(type);
        String mapping = """
            { "doc": { "properties": {
                "f": { "type": "long", "index": false },
                "f_alias": { "type": "alias", "path": "f" }
            } } }""";
        try (Shard shard = shard(SKIPPER_SETTINGS, mapping, docs.stream().map(d -> skipperDocument(d)).toList(), false)) {
            SearchStats stats = exactStats(List.of(shard.context(this)));
            assertEquals(
                new SearchStats.ExactMinMax(true, min(docs), max(docs), DataType.LONG),
                stats.exactMinMax(new FieldAttribute.FieldName("f_alias"))
            );
        }
    }

    public void testExactMinMaxOfFieldWithoutValues() throws IOException {
        List<List<IndexableField>> docs = List.of(List.of(), List.of());
        try (Shard shard = shard(Settings.EMPTY, mapping("long", true), docs, false)) {
            SearchStats stats = exactStats(List.of(shard.context(this)));
            assertEquals(SearchStats.ExactMinMax.noValues(DataType.LONG), stats.exactMinMax(F));
        }
    }

    public void testNoExactMinMaxWithDeletions() throws IOException {
        ExactType type = EXACT_TYPES.get(2);
        List<List<IndexableField>> docs = List.of(
            pointsDocument(type, List.of(1L)),
            pointsDocument(type, List.of(2L)),
            pointsDocument(type, List.of(3L))
        );
        try (Shard shard = shard(Settings.EMPTY, mapping("long", true), docs, true)) {
            assertTrue(shard.reader.leaves().stream().anyMatch(leaf -> leaf.reader().hasDeletions()));
            assertNull(exactStats(List.of(shard.context(this))).exactMinMax(F));
        }
    }

    public void testNoExactMinMaxWithoutPointsOrSkipper() throws IOException {
        List<List<IndexableField>> docs = List.of(List.of(new SortedNumericDocValuesField("f", 1L)));
        try (Shard shard = shard(Settings.EMPTY, mapping("long", false), docs, false)) {
            assertNull(exactStats(List.of(shard.context(this))).exactMinMax(F));
        }
    }

    public void testNoExactMinMaxOfFloatingPoint() throws IOException {
        for (String type : List.of("double", "float", "half_float")) {
            List<List<IndexableField>> docs = List.of(List.of(new DoubleField("f", 1.5, Field.Store.NO)));
            try (Shard shard = shard(Settings.EMPTY, mapping(type, true), docs, false)) {
                assertNull(type, exactStats(List.of(shard.context(this))).exactMinMax(F));
            }
        }
    }

    public void testNoExactMinMaxWithShardFilters() throws IOException {
        ExactType type = EXACT_TYPES.get(2);
        List<List<IndexableField>> docs = List.of(pointsDocument(type, List.of(1L)));
        try (Shard shard = shard(Settings.EMPTY, mapping("long", true), docs, false)) {
            assertNotNull(SearchContextStats.from(List.of(shard.context(this)), false).exactMinMax(F));
            assertNull(SearchContextStats.from(List.of(shard.context(this)), true).exactMinMax(F));
            // without being told whether the shards filter, nothing is assumed exact
            assertNull(SearchContextStats.from(List.of(shard.context(this))).exactMinMax(F));
        }
    }

    public void testExactMinMaxAcrossShards() throws IOException {
        ExactType type = EXACT_TYPES.get(2);
        List<List<Long>> first = randomDocuments(type);
        List<List<Long>> second = randomDocuments(type);
        List<List<Long>> all = new ArrayList<>(first);
        all.addAll(second);
        // the first shard has points, the second a skipper, and a third shard does not map the field
        try (
            Shard pointsShard = shard(
                Settings.EMPTY,
                mapping("long", true),
                first.stream().map(d -> pointsDocument(type, d)).toList(),
                false
            );
            Shard skipperShard = shard(
                SKIPPER_SETTINGS,
                mapping("long", false),
                second.stream().map(d -> skipperDocument(d)).toList(),
                false
            );
            Shard otherShard = shard(
                Settings.EMPTY,
                "{ \"doc\": { \"properties\": { \"other\": { \"type\": \"long\" } } } }",
                List.of(),
                false
            )
        ) {
            SearchStats stats = exactStats(List.of(pointsShard.context(this), skipperShard.context(this), otherShard.context(this)));
            assertEquals(new SearchStats.ExactMinMax(true, min(all), max(all), DataType.LONG), stats.exactMinMax(F));
        }
    }

    /** One shard that cannot tell makes the whole answer unavailable, whichever shard comes first. */
    public void testNoExactMinMaxWhenOneShardHasNoMetadata() throws IOException {
        ExactType type = EXACT_TYPES.get(2);
        List<List<IndexableField>> docs = List.of(pointsDocument(type, List.of(1L)));
        List<List<IndexableField>> docValuesOnly = List.of(List.of(new SortedNumericDocValuesField("f", 5L)));
        try (
            Shard withMetadata = shard(Settings.EMPTY, mapping("long", true), docs, false);
            Shard withoutMetadata = shard(Settings.EMPTY, mapping("long", false), docValuesOnly, false)
        ) {
            assertNull(exactStats(List.of(withMetadata.context(this), withoutMetadata.context(this))).exactMinMax(F));
            assertNull(exactStats(List.of(withoutMetadata.context(this), withMetadata.context(this))).exactMinMax(F));
        }
    }

    public void testExactMinMaxAcrossShardsThatMapIntegerTypesDifferently() throws IOException {
        List<List<IndexableField>> intDocs = List.of(pointsDocument(EXACT_TYPES.get(3), List.of(5L)));
        List<List<IndexableField>> shortDocs = List.of(pointsDocument(EXACT_TYPES.get(4), List.of(2L)));
        try (
            Shard intShard = shard(Settings.EMPTY, mapping("integer", true), intDocs, false);
            Shard shortShard = shard(Settings.EMPTY, mapping("short", true), shortDocs, false)
        ) {
            // both are read as integer, so the bounds of the two can be combined
            assertEquals(
                new SearchStats.ExactMinMax(true, 2L, 5L, DataType.INTEGER),
                exactStats(List.of(intShard.context(this), shortShard.context(this))).exactMinMax(F)
            );
        }
    }

    public void testNoExactMinMaxWhenShardsMapDifferentTypes() throws IOException {
        List<List<IndexableField>> longDocs = List.of(pointsDocument(EXACT_TYPES.get(2), List.of(1L)));
        List<List<IndexableField>> intDocs = List.of(pointsDocument(EXACT_TYPES.get(3), List.of(2L)));
        try (
            Shard longShard = shard(Settings.EMPTY, mapping("long", true), longDocs, false);
            Shard intShard = shard(Settings.EMPTY, mapping("integer", true), intDocs, false)
        ) {
            assertNull(exactStats(List.of(longShard.context(this), intShard.context(this))).exactMinMax(F));
        }
    }

    public void testUnsupportedTypeFieldIsMultiValued() throws IOException {
        final MapperService mapperService = createMapperService("""
            { "doc": { "properties": { "b": { "type": "boolean" } } } }""");

        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(List.of(new StringField("k", "a", Field.Store.NO)));
            writer.forceMerge(1);
            reader = writer.getReader();
        }

        try {
            final SearchStats stats = SearchContextStats.from(List.of(createSearchExecutionContext(mapperService, newSearcher(reader))));
            assertFalse(stats.isSingleValue(new FieldAttribute.FieldName("b")));
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * A shard whose mapping maps every field, and that skipped none, holds no field outside of its mapping. The keys of an
     * object-valued field are part of its value and not fields either.
     */
    public void testMayHoldUnmappedFields() throws IOException {
        MapperService mapsEverything = createMapperService("""
            { "_doc": { "properties": { "field": { "type": "keyword" }, "range": { "type": "integer_range" } } } }""");
        MapperService keepsUnmappedFields = createMapperService("""
            { "_doc": { "dynamic": false, "properties": { "field": { "type": "keyword" }, "span": { "type": "integer_range" } } } }""");
        try {
            withLuceneIndex(
                mapsEverything,
                writer -> writer.addDocuments(
                    mapsEverything.documentMapper().parse(source("{\"field\":\"a\",\"range\":{\"gte\":1,\"lt\":5}}")).docs()
                ),
                mappedReader -> withLuceneIndex(
                    keepsUnmappedFields,
                    writer -> writer.addDocuments(
                        keepsUnmappedFields.documentMapper().parse(source("{\"field\":\"a\",\"unmapped\":\"b\"}")).docs()
                    ),
                    unmappedReader -> {
                        SearchExecutionContext closed = createSearchExecutionContext(mapsEverything, newSearcher(mappedReader));
                        SearchExecutionContext open = createSearchExecutionContext(keepsUnmappedFields, newSearcher(unmappedReader));

                        SearchStats closedOnly = SearchContextStats.from(List.of(closed));
                        assertFalse(closedOnly.mayHoldUnmappedFields());
                        assertFalse(closedOnly.mayHoldUnmappedField(new FieldAttribute.FieldName("unmapped")));
                        assertFalse(closedOnly.mayHoldUnmappedField(new FieldAttribute.FieldName("unmapped.below")));
                        assertFalse(closedOnly.mayHoldUnmappedField(new FieldAttribute.FieldName("range.gte")));

                        // One shard that may hold unmapped fields is enough for the whole node.
                        SearchStats both = SearchContextStats.from(List.of(closed, open));
                        assertTrue(both.mayHoldUnmappedFields());
                        assertTrue(both.mayHoldUnmappedField(new FieldAttribute.FieldName("unmapped")));

                        // A key of the value of a mapped field is not read, even where unmapped fields are kept.
                        SearchStats openOnly = SearchContextStats.from(List.of(open));
                        assertTrue(openOnly.mayHoldUnmappedFields());
                        assertTrue(openOnly.mayHoldUnmappedField(new FieldAttribute.FieldName("unmapped")));
                        assertFalse(openOnly.mayHoldUnmappedField(new FieldAttribute.FieldName("span.gte")));
                        assertTrue(openOnly.mayHoldUnmappedField(new FieldAttribute.FieldName("field.below")));
                    }
                )
            );
        } finally {
            IOUtils.close(mapsEverything, keepsUnmappedFields);
        }
    }

    @After
    public void cleanup() throws IOException {
        IOUtils.close(readers);
        IOUtils.close(mapperServices);
        IOUtils.close(directory);
    }

    /** A shard can query a field from its doc values, as the type it holds the field. */
    public void testShardQueriesDocValues() throws IOException {
        SearchExecutionContext mapped = statsContext("""
            { "doc": { "properties": { "kw": { "type": "keyword" }, "n": { "type": "long" } } } }""");
        assertTrue(isQueryable(mapped, "kw", DataType.KEYWORD));
        assertTrue(isQueryable(mapped, "n", DataType.LONG));
        assertFalse(isQueryable(mapped, "n", DataType.KEYWORD));
    }

    /**
     * A field without doc values cannot be queried as ES|QL reads it, as a filter checks from its doc values that a document holds a
     * single value. The shard matches every document instead, and the filter checks the values it reads.
     */
    public void testShardCannotQueryWithoutDocValues() throws IOException {
        SearchExecutionContext withoutDocValues = statsContext("""
            { "doc": { "properties": { "kw": { "type": "keyword", "doc_values": false } } } }""");
        assertFalse(isQueryable(withoutDocValues, "kw", DataType.KEYWORD));
    }

    /** A shard that cannot hold a field can query it, as nothing matches. */
    public void testShardThatCannotHoldTheFieldCanQueryIt() throws IOException {
        SearchExecutionContext without = statsContext("""
            { "doc": { "properties": { "other": { "type": "keyword" } } } }""");
        assertTrue(isQueryable(without, "kw", DataType.KEYWORD));
    }

    /** A sub-field of a nested object is a field ES|QL does not read, but a query on it could match the copy in the root document. */
    public void testShardCannotQueryNestedSubfield() throws IOException {
        SearchExecutionContext nested = statsContext("""
            { "doc": { "properties": { "item": { "type": "nested", "include_in_root": true,
              "properties": { "value": { "type": "keyword" } } } } } }""");
        assertFalse(isQueryable(nested, "item.value", DataType.KEYWORD));
    }

    /**
     * A field the plan reads that a shard does not map can be queried as the key of a flattened field. Read from {@code _source}, it
     * cannot: the shard checks the values it reads.
     */
    public void testShardQueriesTheFieldsItResolves() throws IOException {
        SearchExecutionContext unmapped = statsContext("""
            { "doc": { "dynamic": false, "properties": { "other": { "type": "keyword" } } } }""");
        assertFalse(isQueryable(new EsqlSearchExecutionContext(unmapped, QueryWarnings.EMIT, Set.of("kw")), "kw", DataType.KEYWORD));

        SearchExecutionContext flattened = statsContext("""
            { "doc": { "properties": { "attrs": { "type": "flattened" } } } }""");
        assertTrue(
            isQueryable(new EsqlSearchExecutionContext(flattened, QueryWarnings.EMIT, Set.of("attrs.bar")), "attrs.bar", DataType.KEYWORD)
        );
        assertFalse("a key the plan does not read is not a field ES|QL reads", isQueryable(flattened, "attrs.bar", DataType.KEYWORD));
    }

    /** A {@code keyword} with a normalizer cannot run a query that compares the values as read. */
    public void testNormalizedKeywordDoesNotCompareValuesAsRead() throws IOException {
        SearchExecutionContext normalized = statsContext("""
            { "doc": { "properties": { "kw": { "type": "keyword", "normalizer": "lowercase" } } } }""");
        assertTrue(SearchContextStats.isQueryable(normalized, "kw", DataType.KEYWORD, false));
        assertFalse(SearchContextStats.isQueryable(normalized, "kw", DataType.KEYWORD, true));
    }

    /** The shards of a node can query a field when each of them can and at least one holds the field. */
    public void testNodeQueriesWhenEveryShardCan() throws IOException {
        SearchExecutionContext mapped = statsContext("""
            { "doc": { "properties": { "kw": { "type": "keyword" } } } }""");
        SearchExecutionContext without = statsContext("""
            { "doc": { "properties": { "other": { "type": "keyword" } } } }""");
        SearchExecutionContext withoutDocValues = statsContext("""
            { "doc": { "properties": { "kw": { "type": "keyword", "doc_values": false } } } }""");
        FieldAttribute.FieldName kw = new FieldAttribute.FieldName("kw");
        assertTrue(SearchContextStats.from(List.of(mapped, without)).isQueryable(kw, DataType.KEYWORD, false));
        assertFalse(SearchContextStats.from(List.of(mapped, withoutDocValues)).isQueryable(kw, DataType.KEYWORD, false));
        assertFalse(SearchContextStats.from(List.of(without)).isQueryable(kw, DataType.KEYWORD, false));
    }

    /** Nested queries compare the child doc values, not a copy of all the children on the parent. */
    public void testNestedChildQueryEligibility() throws IOException {
        SearchExecutionContext mapped = statsContext("""
            { "doc": { "properties": { "items": { "type": "nested", "properties": {
              "price": { "type": "long" },
              "sku": { "type": "keyword" },
              "normalized": { "type": "keyword", "normalizer": "lowercase" },
              "source_only": { "type": "long", "doc_values": false },
              "note": { "type": "text" }
            } } } } }""");
        SearchStats stats = SearchContextStats.from(List.of(mapped));
        assertTrue(stats.nestedFieldIsQueryable(new FieldAttribute.FieldName("items.price"), DataType.LONG));
        assertTrue(stats.nestedFieldIsQueryable(new FieldAttribute.FieldName("items.sku"), DataType.KEYWORD));
        assertFalse(stats.nestedFieldIsQueryable(new FieldAttribute.FieldName("items.price"), DataType.KEYWORD));
        assertFalse(stats.nestedFieldIsQueryable(new FieldAttribute.FieldName("items.normalized"), DataType.KEYWORD));
        assertFalse(stats.nestedFieldIsQueryable(new FieldAttribute.FieldName("items.source_only"), DataType.LONG));
        assertFalse(stats.nestedFieldIsQueryable(new FieldAttribute.FieldName("items.note"), DataType.TEXT));
    }

    public void testNestedQueriesAreAllowedOnlyWhenEveryShardAllowsExpensiveQueries() throws IOException {
        SearchExecutionContext allowed = statsContext("""
            { "doc": { "properties": { "items": { "type": "nested", "properties": { "price": { "type": "long" } } } } } }""");
        SearchExecutionContext refused = new SearchExecutionContext(allowed) {
            @Override
            public boolean allowExpensiveQueries() {
                return false;
            }
        };

        assertTrue(SearchContextStats.from(List.of(allowed)).nestedQueriesAllowed());
        assertFalse(SearchContextStats.from(List.of(refused)).nestedQueriesAllowed());
        assertFalse(SearchContextStats.from(List.of(allowed, refused)).nestedQueriesAllowed());
    }

    /** A runtime field under a nested path is read from the parent document, so a query on the child cannot match what is read. */
    public void testNestedRuntimeChildIsNotQueryable() throws IOException {
        SearchExecutionContext mapped = statsContext("""
            { "doc": {
              "runtime": { "items.calc": { "type": "long" } },
              "properties": { "items": { "type": "nested", "properties": {
                "price": { "type": "long" }
              } } } } }""");
        SearchStats stats = SearchContextStats.from(List.of(mapped));
        assertTrue(stats.nestedFieldIsQueryable(new FieldAttribute.FieldName("items.price"), DataType.LONG));
        assertFalse(stats.nestedFieldIsQueryable(new FieldAttribute.FieldName("items.calc"), DataType.LONG));
    }

    public void testNestedChildThatIsARuntimeFieldOnOneShardIsNotQueryable() throws IOException {
        SearchExecutionContext mapped = statsContext("""
            { "doc": { "properties": { "items": { "type": "nested", "properties": {
              "calc": { "type": "long" }
            } } } } }""");
        SearchExecutionContext runtime = statsContext("""
            { "doc": {
              "runtime": { "items.calc": { "type": "long" } },
              "properties": { "items": { "type": "nested", "properties": {
                "price": { "type": "long" }
              } } } } }""");
        var field = new FieldAttribute.FieldName("items.calc");
        assertTrue(SearchContextStats.from(List.of(mapped)).nestedFieldIsQueryable(field, DataType.LONG));
        assertFalse(SearchContextStats.from(List.of(mapped, runtime)).nestedFieldIsQueryable(field, DataType.LONG));
    }

    /** One incompatible shard must prevent a node-wide prefilter; an entirely unmapped collection is harmless. */
    public void testNestedChildQueryEligibilityAcrossShards() throws IOException {
        SearchExecutionContext mapped = statsContext("""
            { "doc": { "properties": { "items": { "type": "nested", "properties": {
              "sku": { "type": "keyword" }
            } } } } }""");
        SearchExecutionContext normalized = statsContext("""
            { "doc": { "properties": { "items": { "type": "nested", "properties": {
              "sku": { "type": "keyword", "normalizer": "lowercase" }
            } } } } }""");
        SearchExecutionContext missingField = statsContext("""
            { "doc": { "properties": { "items": { "type": "nested", "properties": {
              "other": { "type": "long" }
            } } } } }""");
        SearchExecutionContext unmapped = statsContext("""
            { "doc": { "properties": { "id": { "type": "keyword" } } } }""");
        var field = new FieldAttribute.FieldName("items.sku");
        assertTrue(SearchContextStats.from(List.of(mapped, unmapped)).nestedFieldIsQueryable(field, DataType.KEYWORD));
        assertFalse(SearchContextStats.from(List.of(mapped, normalized)).nestedFieldIsQueryable(field, DataType.KEYWORD));
        assertFalse(SearchContextStats.from(List.of(mapped, missingField)).nestedFieldIsQueryable(field, DataType.KEYWORD));
        assertFalse(SearchContextStats.from(List.of(unmapped)).nestedFieldIsQueryable(field, DataType.KEYWORD));
    }

    /** A full-text search of a nested child runs on the index, so the child must be searchable as the type the plan reads it as. */
    public void testNestedChildSearchEligibility() throws IOException {
        SearchExecutionContext mapped = statsContext("""
            { "doc": { "properties": { "items": { "type": "nested", "properties": {
              "note": { "type": "text" },
              "sku": { "type": "keyword" },
              "normalized": { "type": "keyword", "normalizer": "lowercase" },
              "unindexed": { "type": "text", "index": false },
              "price": { "type": "long" }
            } } } } }""");
        SearchStats stats = SearchContextStats.from(List.of(mapped));
        assertTrue(stats.nestedFieldIsSearchableAs(new FieldAttribute.FieldName("items.note"), DataType.TEXT));
        assertTrue(stats.nestedFieldIsSearchableAs(new FieldAttribute.FieldName("items.sku"), DataType.KEYWORD));
        assertTrue(stats.nestedFieldIsSearchableAs(new FieldAttribute.FieldName("items.normalized"), DataType.KEYWORD));
        assertFalse(stats.nestedFieldIsSearchableAs(new FieldAttribute.FieldName("items.note"), DataType.KEYWORD));
        assertFalse(stats.nestedFieldIsSearchableAs(new FieldAttribute.FieldName("items.unindexed"), DataType.TEXT));
        assertFalse(stats.nestedFieldIsSearchableAs(new FieldAttribute.FieldName("items.missing"), DataType.TEXT));
    }

    public void testNestedRuntimeChildIsNotSearchable() throws IOException {
        SearchExecutionContext runtime = statsContext("""
            { "doc": {
              "runtime": { "items.calc": { "type": "keyword" } },
              "properties": { "items": { "type": "nested", "properties": { "note": { "type": "text" } } } } } }""");
        SearchExecutionContext mapped = statsContext("""
            { "doc": { "properties": { "items": { "type": "nested", "properties": {
              "calc": { "type": "keyword" } } } } } }""");
        var field = new FieldAttribute.FieldName("items.calc");
        assertFalse(SearchContextStats.from(List.of(runtime)).nestedFieldIsSearchableAs(field, DataType.KEYWORD));
        assertFalse(SearchContextStats.from(List.of(mapped, runtime)).nestedFieldIsSearchableAs(field, DataType.KEYWORD));
        assertTrue(SearchContextStats.from(List.of(mapped)).nestedFieldIsSearchableAs(field, DataType.KEYWORD));
    }

    public void testNestedChildSearchEligibilityAcrossShards() throws IOException {
        SearchExecutionContext mapped = statsContext("""
            { "doc": { "properties": { "items": { "type": "nested", "properties": { "note": { "type": "text" } } } } } }""");
        SearchExecutionContext unindexed = statsContext("""
            { "doc": { "properties": { "items": { "type": "nested", "properties": {
              "note": { "type": "text", "index": false } } } } } }""");
        SearchExecutionContext missingField = statsContext("""
            { "doc": { "properties": { "items": { "type": "nested", "properties": { "other": { "type": "long" } } } } } }""");
        SearchExecutionContext unmapped = statsContext("""
            { "doc": { "properties": { "id": { "type": "keyword" } } } }""");
        var field = new FieldAttribute.FieldName("items.note");
        assertTrue(SearchContextStats.from(List.of(mapped, unmapped)).nestedFieldIsSearchableAs(field, DataType.TEXT));
        assertFalse(SearchContextStats.from(List.of(mapped, unindexed)).nestedFieldIsSearchableAs(field, DataType.TEXT));
        assertFalse(SearchContextStats.from(List.of(mapped, missingField)).nestedFieldIsSearchableAs(field, DataType.TEXT));
    }

    public void testNestedChildWithOneValuePerChildIsSingleValued() throws IOException {
        assertTrue(nestedChildIsSingleValued(List.of(List.of(List.of(1L), List.of(2L)))));
    }

    public void testNestedChildWithSeveralValuesInOneChildIsNotSingleValued() throws IOException {
        assertFalse(nestedChildIsSingleValued(List.of(List.of(List.of(1L), List.of(2L, 3L)))));
    }

    /** One shard with a child of several values is enough, whichever shard it is, since the query runs on all of them. */
    public void testNestedChildWithSeveralValuesInOneChildOfOneShardIsNotSingleValued() throws IOException {
        List<List<Long>> singleValued = List.of(List.of(1L), List.of(2L));
        List<List<Long>> multivalued = List.of(List.of(3L), List.of(4L, 5L));
        assertFalse(nestedChildIsSingleValued(List.of(singleValued, multivalued)));
        assertFalse(nestedChildIsSingleValued(List.of(multivalued, singleValued)));
    }

    /**
     * Indexes a shard per entry of {@code shards}, with one Lucene document per child of a nested {@code items.qty} holding the
     * given values, and asks the stats of all the shards about it.
     */
    private boolean nestedChildIsSingleValued(List<List<List<Long>>> shards) throws IOException {
        List<Closeable> toClose = new ArrayList<>();
        try {
            List<SearchExecutionContext> contexts = new ArrayList<>();
            for (List<List<Long>> children : shards) {
                MapperService mapperService = createMapperService("""
                    { "doc": { "properties": { "items": { "type": "nested", "properties": { "qty": { "type": "long" } } } } } }""");
                Directory dir = newDirectory();
                IndexReader reader;
                try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                    for (List<Long> values : children) {
                        writer.addDocument(
                            values.stream().map(value -> (IndexableField) new LongField("items.qty", value, Field.Store.NO)).toList()
                        );
                    }
                    writer.forceMerge(1);
                    reader = writer.getReader();
                }
                toClose.add(reader);
                toClose.add(mapperService);
                toClose.add(dir);
                contexts.add(createSearchExecutionContext(mapperService, newSearcher(reader)));
            }
            return SearchContextStats.from(contexts).nestedFieldIsSingleValued(new FieldAttribute.FieldName("items.qty"));
        } finally {
            IOUtils.close(toClose);
        }
    }

    private static boolean isQueryable(SearchExecutionContext context, String field, DataType type) {
        return SearchContextStats.isQueryable(context, field, type, false);
    }

    /** The default analyzer, and a {@code lowercase} normalizer for the keywords that normalize their values. */
    @Override
    protected IndexAnalyzers createIndexAnalyzers(IndexSettings indexSettings) {
        return IndexAnalyzers.of(
            Map.of("default", new NamedAnalyzer("default", AnalyzerScope.INDEX, new StandardAnalyzer())),
            Map.of("lowercase", new NamedAnalyzer("lowercase", AnalyzerScope.INDEX, new LowercaseNormalizer()))
        );
    }

    private SearchExecutionContext statsContext(String mapping) throws IOException {
        MapperService mapperService = createMapperService(mapping);
        mapperServices.add(mapperService);
        return createSearchExecutionContext(mapperService);
    }

    /**
     * The distinct values of a keyword are the terms of all segments of all shards, sorted. A shard that does not map the
     * field has none.
     */
    public void testDistinctValues() throws IOException {
        final MapperService mappedService = createMapperService("""
            { "doc": { "properties": { "kw": { "type": "keyword" } } } }""");
        final MapperService otherService = createMapperService("""
            { "doc": { "properties": { "kw": { "type": "keyword" } } } }""");
        final MapperService unmappedService = createMapperService("""
            { "doc": { "properties": { "other": { "type": "long" } } } }""");

        final Directory mappedDir = newDirectory();
        final Directory otherDir = newDirectory();
        final Directory unmappedDir = newDirectory();
        final DirectoryReader mappedReader;
        final DirectoryReader otherReader;
        final DirectoryReader unmappedReader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), mappedDir)) {
            writer.addDocument(keywordDocument("kw", "b"));
            writer.addDocument(keywordDocument("kw", "c", "a"));
            writer.commit();
            writer.addDocument(keywordDocument("kw", "b"));
            writer.addDocument(keywordDocument("kw", ""));
            writer.addDocument(List.of(new LongField("other", 1L, Field.Store.NO)));
            mappedReader = writer.getReader();
        }
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), otherDir)) {
            writer.addDocument(keywordDocument("kw", "d"));
            writer.addDocument(keywordDocument("kw", "a"));
            otherReader = writer.getReader();
        }
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), unmappedDir)) {
            writer.addDocument(List.of(new LongField("other", 1L, Field.Store.NO)));
            unmappedReader = writer.getReader();
        }

        try {
            final SearchStats stats = SearchContextStats.from(
                List.of(
                    createSearchExecutionContext(mappedService, newSearcher(mappedReader)),
                    createSearchExecutionContext(unmappedService, newSearcher(unmappedReader)),
                    createSearchExecutionContext(otherService, newSearcher(otherReader))
                ),
                false
            );
            FieldAttribute.FieldName field = new FieldAttribute.FieldName("kw");
            List<BytesRef> values = List.of(new BytesRef(""), new BytesRef("a"), new BytesRef("b"), new BytesRef("c"), new BytesRef("d"));
            assertEquals(values, stats.distinctKeywordValues(field, between(5, 100)));
            assertNull(stats.distinctKeywordValues(field, between(0, 4)));
            // Not a keyword
            assertNull(stats.distinctKeywordValues(new FieldAttribute.FieldName("other"), 100));
            // Not mapped anywhere
            assertEquals(List.of(), stats.distinctKeywordValues(new FieldAttribute.FieldName("missing"), 100));
        } finally {
            IOUtils.close(mappedReader, otherReader, unmappedReader, mappedService, otherService, unmappedService);
            IOUtils.close(mappedDir, otherDir, unmappedDir);
        }
    }

    /**
     * The values that {@code ignore_above} skips are not indexed, and not read from the doc values either: the terms are
     * still the values.
     */
    public void testDistinctValuesWithIgnoreAbove() throws IOException {
        final MapperService mapperService = createMapperService("""
            { "doc": { "properties": { "kw": { "type": "keyword", "ignore_above": 2 } } } }""");
        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            // What the mapper writes for "a", for "bb" and for a value that is too long: nothing
            writer.addDocument(keywordDocument("kw", "a"));
            writer.addDocument(keywordDocument("kw", "bb"));
            writer.addDocument(List.of(new LongField("other", 1L, Field.Store.NO)));
            reader = writer.getReader();
        }
        try {
            final SearchStats stats = SearchContextStats.from(
                List.of(createSearchExecutionContext(mapperService, newSearcher(reader))),
                false
            );
            assertEquals(
                List.of(new BytesRef("a"), new BytesRef("bb")),
                stats.distinctKeywordValues(new FieldAttribute.FieldName("kw"), 100)
            );
        } finally {
            IOUtils.close(reader, mapperService, dir);
        }
    }

    /**
     * A shard that reads an empty string as a null holds none, and answers a term query for one with its documents that
     * hold no value. The values are not listed if another shard holds an empty string.
     */
    public void testDistinctValuesWithEmptyStringAsNull() throws IOException {
        final Settings emptyAsNull = Settings.builder().put(FieldMapper.EMPTY_KEYWORD_STRING_AS_NULL_SETTING.getKey(), true).build();
        final String mapping = """
            { "doc": { "properties": { "kw": { "type": "keyword" } } } }""";
        for (boolean otherShardHoldsEmptyString : new boolean[] { true, false }) {
            final MapperService emptyAsNullService = createMapperService(emptyAsNull, mapping);
            final MapperService otherService = createMapperService(mapping);
            final Directory emptyAsNullDir = newDirectory();
            final Directory otherDir = newDirectory();
            final DirectoryReader emptyAsNullReader;
            final DirectoryReader otherReader;
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), emptyAsNullDir)) {
                writer.addDocument(keywordDocument("kw", "a"));
                emptyAsNullReader = writer.getReader();
            }
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), otherDir)) {
                writer.addDocument(keywordDocument("kw", otherShardHoldsEmptyString ? "" : "b"));
                otherReader = writer.getReader();
            }
            try {
                final SearchStats stats = SearchContextStats.from(
                    List.of(
                        createSearchExecutionContext(emptyAsNullService, newSearcher(emptyAsNullReader)),
                        createSearchExecutionContext(otherService, newSearcher(otherReader))
                    ),
                    false
                );
                List<BytesRef> values = stats.distinctKeywordValues(new FieldAttribute.FieldName("kw"), 100);
                if (otherShardHoldsEmptyString) {
                    assertNull(values);
                } else {
                    assertEquals(List.of(new BytesRef("a"), new BytesRef("b")), values);
                }
            } finally {
                IOUtils.close(emptyAsNullReader, otherReader, emptyAsNullService, otherService, emptyAsNullDir, otherDir);
            }
        }
    }

    /**
     * The distinct values are not listed where the terms of the index are not the values that are read for every document.
     */
    public void testDistinctValuesNotListed() throws IOException {
        for (String mapping : List.of(
            "\"type\": \"keyword\", \"normalizer\": \"lowercase\"",
            "\"type\": \"keyword\", \"index\": false",
            "\"type\": \"keyword\", \"doc_values\": false",
            "\"type\": \"text\"",
            "\"type\": \"ip\""
        )) {
            final MapperService keywordService = createMapperService("""
                { "doc": { "properties": { "kw": { "type": "keyword" } } } }""");
            final MapperService otherService = createMapperService("{ \"doc\": { \"properties\": { \"kw\": { " + mapping + " } } } }");
            final Directory keywordDir = newDirectory();
            final Directory otherDir = newDirectory();
            final DirectoryReader keywordReader;
            final DirectoryReader otherReader;
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), keywordDir)) {
                writer.addDocument(keywordDocument("kw", "a"));
                keywordReader = writer.getReader();
            }
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), otherDir)) {
                writer.addDocument(List.of(new LongField("other", 1L, Field.Store.NO)));
                otherReader = writer.getReader();
            }
            try {
                final SearchStats stats = SearchContextStats.from(
                    List.of(
                        createSearchExecutionContext(keywordService, newSearcher(keywordReader)),
                        createSearchExecutionContext(otherService, newSearcher(otherReader))
                    ),
                    false
                );
                assertNull(mapping, stats.distinctKeywordValues(new FieldAttribute.FieldName("kw"), 100));
            } finally {
                IOUtils.close(keywordReader, otherReader, keywordService, otherService, keywordDir, otherDir);
            }
        }
    }

    /**
     * The terms of the index include the values of the documents that a shard filter or document level security hides. They
     * are not listed then, as they would show in the plan of a user who must not see them.
     */
    public void testDistinctValuesWithHiddenDocuments() throws IOException {
        final MapperService mapperService = createMapperService("""
            { "doc": { "properties": { "kw": { "type": "keyword" } } } }""");
        final Directory dir = newDirectory();
        final DirectoryReader reader;
        try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(keywordDocument("kw", "visible"));
            writer.addDocument(keywordDocument("kw", "hidden"));
            reader = writer.getReader();
        }
        final DocumentSubsetBitsetCache bitsetCache = new DocumentSubsetBitsetCache(Settings.EMPTY);
        try {
            FieldAttribute.FieldName field = new FieldAttribute.FieldName("kw");
            SearchExecutionContext all = createSearchExecutionContext(mapperService, newSearcher(reader));
            assertEquals(
                List.of(new BytesRef("hidden"), new BytesRef("visible")),
                SearchContextStats.from(List.of(all), false).distinctKeywordValues(field, 100)
            );
            // A shard filter, such as the filter of an index alias
            assertNull(SearchContextStats.from(List.of(all), true).distinctKeywordValues(field, 100));

            // Document level security, with other readers around it as a shard has
            DirectoryReader secured = DocumentSubsetReader.wrap(
                ElasticsearchDirectoryReader.wrap(reader, new ShardId("index", "_na_", 0)),
                bitsetCache,
                new TermQuery(new Term("kw", "visible"))
            );
            if (randomBoolean()) {
                secured = new FilterDirectoryReader(secured, new FilterDirectoryReader.SubReaderWrapper() {
                    @Override
                    public LeafReader wrap(LeafReader leaf) {
                        return leaf;
                    }
                }) {
                    @Override
                    protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public CacheHelper getReaderCacheHelper() {
                        return in.getReaderCacheHelper();
                    }
                };
            }
            SearchExecutionContext some = createSearchExecutionContext(mapperService, new IndexSearcher(secured));
            assertNull(SearchContextStats.from(List.of(some), false).distinctKeywordValues(field, 100));
            assertNull(SearchContextStats.from(List.of(all, some), false).distinctKeywordValues(field, 100));
        } finally {
            IOUtils.close(reader, mapperService, dir);
            bitsetCache.close();
        }
    }

    private static List<IndexableField> keywordDocument(String field, String... values) {
        List<IndexableField> document = new ArrayList<>();
        for (String value : values) {
            document.add(new StringField(field, value, Field.Store.NO));
            document.add(new SortedSetDocValuesField(field, new BytesRef(value)));
        }
        return document;
    }
}
