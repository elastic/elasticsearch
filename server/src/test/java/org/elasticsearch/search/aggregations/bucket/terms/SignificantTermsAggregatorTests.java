/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations.bucket.terms;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.SparseFixedBitSet;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.BinaryFieldMapper;
import org.elasticsearch.index.mapper.BooleanFieldMapper;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.mapper.NumberFieldMapper.NumberFieldType;
import org.elasticsearch.index.mapper.NumberFieldMapper.NumberType;
import org.elasticsearch.index.mapper.RangeFieldMapper;
import org.elasticsearch.index.mapper.RangeType;
import org.elasticsearch.index.mapper.TextFieldMapper;
import org.elasticsearch.index.mapper.TextFieldMapper.TextFieldType;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.lucene.search.cost.FixedBitSetCost;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.AggregationBuilder;
import org.elasticsearch.search.aggregations.Aggregator;
import org.elasticsearch.search.aggregations.AggregatorTestCase;
import org.elasticsearch.search.aggregations.CardinalityUpperBound;
import org.elasticsearch.search.aggregations.bucket.sampler.random.InternalRandomSampler;
import org.elasticsearch.search.aggregations.bucket.sampler.random.RandomSamplerAggregationBuilder;
import org.elasticsearch.search.aggregations.bucket.terms.SignificanceLookup.BackgroundFrequencyForBytes;
import org.elasticsearch.search.aggregations.bucket.terms.SignificanceLookup.BackgroundFrequencyForLong;
import org.elasticsearch.search.aggregations.bucket.terms.SignificantTermsAggregatorFactory.ExecutionMode;
import org.elasticsearch.search.aggregations.bucket.terms.heuristic.ChiSquare;
import org.elasticsearch.search.aggregations.bucket.terms.heuristic.GND;
import org.elasticsearch.search.aggregations.bucket.terms.heuristic.JLHScore;
import org.elasticsearch.search.aggregations.bucket.terms.heuristic.MutualInformation;
import org.elasticsearch.search.aggregations.bucket.terms.heuristic.PercentageScore;
import org.elasticsearch.search.aggregations.bucket.terms.heuristic.SignificanceHeuristic;
import org.elasticsearch.search.aggregations.support.AggregationContext;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.search.aggregations.support.SamplingContext;
import org.elasticsearch.search.aggregations.support.ValuesSourceType;
import org.elasticsearch.search.internal.ContextIndexSearcher;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;

import static org.elasticsearch.search.aggregations.AggregationBuilders.significantTerms;
import static org.elasticsearch.search.aggregations.bucket.terms.TermsAggregatorTests.doc;
import static org.elasticsearch.test.InternalAggregationTestCase.DEFAULT_MAX_BUCKETS;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

public class SignificantTermsAggregatorTests extends AggregatorTestCase {

    static SignificanceHeuristic getRandomSignificanceheuristic() {
        List<SignificanceHeuristic> heuristics = new ArrayList<>();
        heuristics.add(new JLHScore());
        heuristics.add(new MutualInformation(randomBoolean(), randomBoolean()));
        heuristics.add(new GND(randomBoolean()));
        heuristics.add(new ChiSquare(randomBoolean(), randomBoolean()));
        heuristics.add(new PercentageScore());
        return heuristics.get(randomInt(4));
    }

    @Override
    protected AggregationBuilder createAggBuilderForTypeTest(MappedFieldType fieldType, String fieldName) {
        return new SignificantTermsAggregationBuilder("foo").field(fieldName);
    }

    @Override
    protected List<ValuesSourceType> getSupportedValuesSourceTypes() {
        return List.of(
            CoreValuesSourceType.NUMERIC,
            CoreValuesSourceType.KEYWORD,
            CoreValuesSourceType.BOOLEAN,
            CoreValuesSourceType.DATE,
            CoreValuesSourceType.IP
        );
    }

    @Override
    protected List<String> unsupportedMappedFieldTypes() {
        return List.of(
            NumberFieldMapper.NumberType.DOUBLE.typeName(), // floating points are not supported at all
            NumberFieldMapper.NumberType.FLOAT.typeName(),
            NumberFieldMapper.NumberType.HALF_FLOAT.typeName(),
            BinaryFieldMapper.CONTENT_TYPE // binary fields are not supported because they cannot be searched
        );
    }

    public void testSignificance(SignificanceHeuristic heuristic) throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        textFieldType.setFielddata(true);

        IndexWriterConfig indexWriterConfig = newIndexWriterConfig(new StandardAnalyzer());
        indexWriterConfig.setMaxBufferedDocs(100);
        indexWriterConfig.setRAMBufferSizeMB(100); // flush on open to have a single segment

        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, indexWriterConfig)) {
            addMixedTextDocs(w);

            SignificantTermsAggregationBuilder sigAgg = new SignificantTermsAggregationBuilder("sig_text").field("text");
            sigAgg.executionHint(randomExecutionHint());
            if (randomBoolean()) {
                // Use a background filter which just happens to be same scope as whole-index.
                sigAgg.backgroundFilter(QueryBuilders.termsQuery("text", "common"));
            }

            SignificantTermsAggregationBuilder sigNumAgg = new SignificantTermsAggregationBuilder("sig_number").field("long_field");
            sigNumAgg.executionHint(randomExecutionHint());

            try (DirectoryReader reader = DirectoryReader.open(w)) {
                assertEquals("test expects a single segment", 1, reader.leaves().size());
                // Search "odd"
                SignificantStringTerms terms = searchAndReduce(
                    reader,
                    new AggTestConfig(sigAgg, textFieldType).withQuery(new TermQuery(new Term("text", "odd")))
                );

                assertThat(terms.getSubsetSize(), equalTo(5L));
                assertEquals(1, terms.getBuckets().size());
                assertNull(terms.getBucketByKey("even"));
                assertNull(terms.getBucketByKey("common"));
                assertNotNull(terms.getBucketByKey("odd"));

                // Search even
                terms = searchAndReduce(
                    reader,
                    new AggTestConfig(sigAgg, textFieldType).withQuery(new TermQuery(new Term("text", "even")))
                );

                assertThat(terms.getSubsetSize(), equalTo(5L));
                assertEquals(1, terms.getBuckets().size());
                assertNull(terms.getBucketByKey("odd"));
                assertNull(terms.getBucketByKey("common"));
                assertNotNull(terms.getBucketByKey("even"));

                // Search odd with regex includeexcludes
                sigAgg.includeExclude(new IncludeExclude("o.d", null, null, null));
                terms = searchAndReduce(reader, new AggTestConfig(sigAgg, textFieldType).withQuery(new TermQuery(new Term("text", "odd"))));
                assertThat(terms.getSubsetSize(), equalTo(5L));
                assertEquals(1, terms.getBuckets().size());
                assertNotNull(terms.getBucketByKey("odd"));
                assertNull(terms.getBucketByKey("common"));
                assertNull(terms.getBucketByKey("even"));

                // Search with string-based includeexcludes
                SortedSet<BytesRef> oddStrings = new TreeSet<>(Set.of(new BytesRef("odd"), new BytesRef("weird")));
                SortedSet<BytesRef> evenStrings = new TreeSet<>(Set.of(new BytesRef("even"), new BytesRef("regular")));

                sigAgg.includeExclude(new IncludeExclude(null, null, oddStrings, evenStrings));
                sigAgg.significanceHeuristic(heuristic);
                terms = searchAndReduce(reader, new AggTestConfig(sigAgg, textFieldType).withQuery(new TermQuery(new Term("text", "odd"))));
                assertThat(terms.getSubsetSize(), equalTo(5L));
                assertEquals(1, terms.getBuckets().size());
                assertNotNull(terms.getBucketByKey("odd"));
                assertNull(terms.getBucketByKey("weird"));
                assertNull(terms.getBucketByKey("common"));
                assertNull(terms.getBucketByKey("even"));
                assertNull(terms.getBucketByKey("regular"));

                sigAgg.includeExclude(new IncludeExclude(null, null, evenStrings, oddStrings));
                terms = searchAndReduce(reader, new AggTestConfig(sigAgg, textFieldType).withQuery(new TermQuery(new Term("text", "odd"))));
                assertThat(terms.getSubsetSize(), equalTo(5L));
                assertEquals(0, terms.getBuckets().size());
                assertNull(terms.getBucketByKey("odd"));
                assertNull(terms.getBucketByKey("weird"));
                assertNull(terms.getBucketByKey("common"));
                assertNull(terms.getBucketByKey("even"));
                assertNull(terms.getBucketByKey("regular"));

            }
        }
    }

    /**
     * The include/exclude regex is bounded by {@code index.max_regex_length}, like the regexp query, on an unmapped field
     * too: that one builds no filter, so the pattern is checked before the aggregator is built.
     */
    public void testIncludeExcludeRegexLengthLimit() throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        textFieldType.setFielddata(true);
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, newIndexWriterConfig(new StandardAnalyzer()))) {
            addMixedTextDocs(w);
            int maxRegexLength = IndexSettings.MAX_REGEX_LENGTH_SETTING.getDefault(Settings.EMPTY);
            String tooLong = "a".repeat(maxRegexLength + 1);
            try (DirectoryReader reader = DirectoryReader.open(w)) {
                for (String field : List.of("text", "unmapped_field")) {
                    SignificantTermsAggregationBuilder sigAgg = new SignificantTermsAggregationBuilder("sig_text").field(field)
                        .executionHint(randomExecutionHint())
                        .includeExclude(
                            randomBoolean() ? new IncludeExclude(tooLong, null, null, null) : new IncludeExclude(null, tooLong, null, null)
                        );
                    IllegalArgumentException e = expectThrows(
                        IllegalArgumentException.class,
                        () -> searchAndReduce(
                            reader,
                            new AggTestConfig(sigAgg, textFieldType).withQuery(new TermQuery(new Term("text", "odd")))
                        )
                    );
                    assertThat(e.getMessage(), containsString("allowed maximum of [" + maxRegexLength + "]"));
                    assertThat(e.getMessage(), containsString(IndexSettings.MAX_REGEX_LENGTH_SETTING.getKey()));
                }
            }
        }
    }

    /**
     * Uses the significant terms aggregation to find the keywords in text fields
     */
    public void testSignificance() throws IOException {
        testSignificance(getRandomSignificanceheuristic());
    }

    /**
     * Test to make sure foreground and background sets (when sampling) are over the same doc sets
     *
     * @throws IOException on test setup failure
     */
    public void testSamplingConsistency() throws IOException {
        IndexWriterConfig indexWriterConfig = newIndexWriterConfig(new StandardAnalyzer());
        indexWriterConfig.setMaxBufferedDocs(10_000);
        indexWriterConfig.setRAMBufferSizeMB(10_000); // flush on open to have a single segment
        assertSamplingConsistency(indexWriterConfig, randomBoolean());
    }

    public void testSamplingConsistencyOverSeveralSegments() throws IOException {
        IndexWriterConfig indexWriterConfig = newIndexWriterConfig(new StandardAnalyzer());
        indexWriterConfig.setMaxBufferedDocs(1_000);
        indexWriterConfig.setMergePolicy(NoMergePolicy.INSTANCE);
        // An aggregator for each segment would count its background over all the segments.
        assertSamplingConsistency(indexWriterConfig, false);
    }

    private void assertSamplingConsistency(IndexWriterConfig indexWriterConfig, boolean splitLeavesIntoSeparateAggregators)
        throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        textFieldType.setFielddata(true);

        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, indexWriterConfig)) {
            addManyMixedTextDocs(w);
            RandomSamplerAggregationBuilder randomSamplerAggregationBuilder = new RandomSamplerAggregationBuilder("random").setProbability(
                0.5
            );

            SignificantTermsAggregationBuilder sigAgg = new SignificantTermsAggregationBuilder("sig_text").field("text");
            sigAgg.executionHint(randomExecutionHint());
            if (randomBoolean()) {
                // Use a background filter which just happens to be same scope as whole-index.
                sigAgg.backgroundFilter(QueryBuilders.termsQuery("text", "common"));
            }

            randomSamplerAggregationBuilder.subAggregation(sigAgg);

            try (DirectoryReader reader = DirectoryReader.open(w)) {
                // Match all so background and foreground should be the same size
                // randomly select the query, but both should hit the same docs, which is all of them.
                InternalRandomSampler randomSampler = searchAndReduce(
                    reader,
                    new AggTestConfig(randomSamplerAggregationBuilder, textFieldType).withQuery(
                        randomBoolean() ? Queries.ALL_DOCS_INSTANCE : new TermQuery(new Term("text", "common"))
                    ).withSplitLeavesIntoSeperateAggregators(splitLeavesIntoSeparateAggregators)
                );
                SignificantStringTerms terms = randomSampler.getAggregations().get("sig_text");
                assertThat(Strings.toString(terms), terms.subsetSize, equalTo(terms.supersetSize));
            }
        }
    }

    /**
     * Uses the significant terms aggregation to find the keywords in numeric
     * fields
     */
    public void testNumericSignificance() throws IOException {
        NumberFieldType longFieldType = new NumberFieldMapper.NumberFieldType("long_field", NumberFieldMapper.NumberType.LONG);

        IndexWriterConfig indexWriterConfig = newIndexWriterConfig();
        indexWriterConfig.setMaxBufferedDocs(100);
        indexWriterConfig.setRAMBufferSizeMB(100); // flush on open to have a single segment
        final long ODD_VALUE = 3;
        final long EVEN_VALUE = 6;
        final long COMMON_VALUE = 2;

        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, indexWriterConfig)) {

            for (int i = 0; i < 10; i++) {
                LuceneDocument doc = new LuceneDocument();
                if (i % 2 == 0) {
                    NumberType.LONG.addFields(doc, "long_field", ODD_VALUE, IndexType.points(true, true), false);
                    doc.add(new Field("text", "odd", TextFieldMapper.Defaults.FIELD_TYPE));
                } else {
                    NumberType.LONG.addFields(doc, "long_field", EVEN_VALUE, IndexType.points(true, true), false);
                    doc.add(new Field("text", "even", TextFieldMapper.Defaults.FIELD_TYPE));
                }
                NumberType.LONG.addFields(doc, "long_field", COMMON_VALUE, IndexType.points(true, true), false);
                w.addDocument(doc);
            }

            SignificantTermsAggregationBuilder sigNumAgg = new SignificantTermsAggregationBuilder("sig_number").field("long_field");
            sigNumAgg.executionHint(randomExecutionHint());

            try (DirectoryReader reader = DirectoryReader.open(w)) {
                assertEquals("test expects a single segment", 1, reader.leaves().size());
                // Search "odd"
                SignificantLongTerms terms = searchAndReduce(
                    reader,
                    new AggTestConfig(sigNumAgg, longFieldType).withQuery(new TermQuery(new Term("text", "odd")))
                );
                assertEquals(1, terms.getBuckets().size());
                assertThat(terms.getSubsetSize(), equalTo(5L));

                assertNull(terms.getBucketByKey(Long.toString(EVEN_VALUE)));
                assertNull(terms.getBucketByKey(Long.toString(COMMON_VALUE)));
                assertNotNull(terms.getBucketByKey(Long.toString(ODD_VALUE)));

                terms = searchAndReduce(
                    reader,
                    new AggTestConfig(sigNumAgg, longFieldType).withQuery(new TermQuery(new Term("text", "even")))
                );
                assertEquals(1, terms.getBuckets().size());
                assertThat(terms.getSubsetSize(), equalTo(5L));

                assertNull(terms.getBucketByKey(Long.toString(ODD_VALUE)));
                assertNull(terms.getBucketByKey(Long.toString(COMMON_VALUE)));
                assertNotNull(terms.getBucketByKey(Long.toString(EVEN_VALUE)));

            }
        }
    }

    /**
     * Uses the significant terms aggregation on an index with unmapped field
     */
    public void testUnmapped() throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        textFieldType.setFielddata(true);

        IndexWriterConfig indexWriterConfig = newIndexWriterConfig(new StandardAnalyzer());
        indexWriterConfig.setMaxBufferedDocs(100);
        indexWriterConfig.setRAMBufferSizeMB(100); // flush on open to have a single segment
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, indexWriterConfig)) {
            addMixedTextDocs(w);

            // Attempt aggregation on unmapped field
            SignificantTermsAggregationBuilder sigAgg = new SignificantTermsAggregationBuilder("sig_text").field("unmapped_field");
            sigAgg.executionHint(randomExecutionHint());

            try (DirectoryReader reader = DirectoryReader.open(w)) {
                assertEquals("test expects a single segment", 1, reader.leaves().size());

                // Search "odd"
                SignificantTerms terms = searchAndReduce(
                    reader,
                    new AggTestConfig(sigAgg, textFieldType).withQuery(new TermQuery(new Term("text", "odd")))
                );
                assertEquals(0, terms.getBuckets().size());

                assertNull(terms.getBucketByKey("even"));
                assertNull(terms.getBucketByKey("common"));
                assertNull(terms.getBucketByKey("odd"));

            }
        }
    }

    /**
     * Uses the significant terms aggregation on a range field
     */
    public void testRangeField() throws IOException {
        RangeType rangeType = RangeType.DOUBLE;
        final String fieldName = "rangeField";
        MappedFieldType fieldType = new RangeFieldMapper.RangeFieldType(fieldName, rangeType);

        IndexWriterConfig indexWriterConfig = newIndexWriterConfig();
        indexWriterConfig.setMaxBufferedDocs(100);
        indexWriterConfig.setRAMBufferSizeMB(100); // flush on open to have a single segment
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, indexWriterConfig)) {
            for (RangeFieldMapper.Range range : new RangeFieldMapper.Range[] {
                new RangeFieldMapper.Range(rangeType, 1L, 5L, true, true),
                new RangeFieldMapper.Range(rangeType, -3L, 4L, true, true),
                new RangeFieldMapper.Range(rangeType, 4L, 13L, true, true),
                new RangeFieldMapper.Range(rangeType, 42L, 49L, true, true), }) {
                Document doc = new Document();
                BytesRef encodedRange = rangeType.encodeRanges(Collections.singleton(range));
                doc.add(new BinaryDocValuesField("field", encodedRange));
                w.addDocument(doc);
            }

            // Attempt aggregation on range field
            SignificantTermsAggregationBuilder sigAgg = new SignificantTermsAggregationBuilder("sig_text").field(fieldName);
            sigAgg.executionHint(randomExecutionHint());

            try (DirectoryReader reader = DirectoryReader.open(w)) {
                expectThrows(IllegalArgumentException.class, () -> searchAndReduce(reader, new AggTestConfig(sigAgg, fieldType)));
            }
        }
    }

    /**
     * significant_terms rejects floating point fields as a bad request (400) rather than an internal error (500).
     */
    public void testFloatingPointFieldRejected() throws IOException {
        NumberType numberType = randomFrom(NumberType.DOUBLE, NumberType.FLOAT, NumberType.HALF_FLOAT);
        NumberFieldType fieldType = new NumberFieldMapper.NumberFieldType("float_field", numberType);
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
            LuceneDocument doc = new LuceneDocument();
            numberType.addFields(doc, "float_field", 1.5, IndexType.points(true, true), false);
            w.addDocument(doc);
            SignificantTermsAggregationBuilder sigAgg = new SignificantTermsAggregationBuilder("sig_float").field("float_field");
            try (DirectoryReader reader = DirectoryReader.open(w)) {
                IllegalArgumentException e = expectThrows(
                    IllegalArgumentException.class,
                    () -> searchAndReduce(reader, new AggTestConfig(sigAgg, fieldType))
                );
                assertThat(e.getMessage(), equalTo("Aggregation [sig_float] does not support floating point values"));
            }
        }
    }

    public void testFieldAlias() throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        textFieldType.setFielddata(true);

        IndexWriterConfig indexWriterConfig = newIndexWriterConfig(new StandardAnalyzer());
        indexWriterConfig.setMaxBufferedDocs(100);
        indexWriterConfig.setRAMBufferSizeMB(100); // flush on open to have a single segment

        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, indexWriterConfig)) {
            addMixedTextDocs(w);

            SignificantTermsAggregationBuilder agg = significantTerms("sig_text").field("text");
            SignificantTermsAggregationBuilder aliasAgg = significantTerms("sig_text").field("text-alias");

            String executionHint = randomExecutionHint();
            agg.executionHint(executionHint);
            aliasAgg.executionHint(executionHint);

            if (randomBoolean()) {
                // Use a background filter which just happens to be same scope as whole-index.
                QueryBuilder backgroundFilter = QueryBuilders.termsQuery("text", "common");
                agg.backgroundFilter(backgroundFilter);
                aliasAgg.backgroundFilter(backgroundFilter);
            }

            try (DirectoryReader reader = DirectoryReader.open(w)) {
                assertEquals("test expects a single segment", 1, reader.leaves().size());
                SignificantTerms evenTerms = searchAndReduce(
                    reader,
                    new AggTestConfig(agg, textFieldType).withQuery(new TermQuery(new Term("text", "even")))
                );
                SignificantTerms aliasEvenTerms = searchAndReduce(
                    reader,
                    new AggTestConfig(aliasAgg, textFieldType).withQuery(new TermQuery(new Term("text", "even")))
                );

                assertFalse(evenTerms.getBuckets().isEmpty());
                assertEquals(evenTerms, aliasEvenTerms);

                SignificantTerms oddTerms = searchAndReduce(
                    reader,
                    new AggTestConfig(agg, textFieldType).withQuery(new TermQuery(new Term("text", "odd")))
                );
                SignificantTerms aliasOddTerms = searchAndReduce(
                    reader,
                    new AggTestConfig(aliasAgg, textFieldType).withQuery(new TermQuery(new Term("text", "odd")))
                );

                assertFalse(oddTerms.getBuckets().isEmpty());
                assertEquals(oddTerms, aliasOddTerms);
            }
        }
    }

    public void testFieldBackground() throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        textFieldType.setFielddata(true);

        IndexWriterConfig indexWriterConfig = newIndexWriterConfig(new StandardAnalyzer());
        indexWriterConfig.setMaxBufferedDocs(100);
        indexWriterConfig.setRAMBufferSizeMB(100); // flush on open to have a single segment

        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, indexWriterConfig)) {
            addMixedTextDocs(w);

            SignificantTermsAggregationBuilder agg = significantTerms("sig_text").field("text");
            SignificantTermsAggregationBuilder backgroundAgg = significantTerms("sig_text").field("text");

            String executionHint = randomExecutionHint();
            agg.executionHint(executionHint);
            backgroundAgg.executionHint(executionHint);

            QueryBuilder backgroundFilter = QueryBuilders.termsQuery("text", "odd");
            backgroundAgg.backgroundFilter(backgroundFilter);

            try (DirectoryReader reader = DirectoryReader.open(w)) {
                assertEquals("test expects a single segment", 1, reader.leaves().size());
                SignificantTerms evenTerms = searchAndReduce(
                    reader,
                    new AggTestConfig(agg, textFieldType).withQuery(new TermQuery(new Term("text", "even")))
                );
                SignificantTerms backgroundEvenTerms = searchAndReduce(
                    reader,
                    new AggTestConfig(backgroundAgg, textFieldType).withQuery(new TermQuery(new Term("text", "even")))
                );

                assertFalse(evenTerms.getBuckets().isEmpty());
                assertFalse(backgroundEvenTerms.getBuckets().isEmpty());
                assertEquals(((InternalMappedSignificantTerms) evenTerms).getSubsetSize(), 5);
                assertEquals(((InternalMappedSignificantTerms) evenTerms).getSupersetSize(), 10);
                assertEquals(((InternalMappedSignificantTerms) backgroundEvenTerms).getSubsetSize(), 5);
                assertEquals(((InternalMappedSignificantTerms) backgroundEvenTerms).getSupersetSize(), 5);
            }
        }
    }

    /**
     * With a background filter, the first frequency looked up keeps a bit set of the filter's matches per segment. It is charged to
     * the request circuit breaker until the lookup of frequencies is closed.
     */
    public void testBackgroundFilterBitSetIsChargedUntilFrequenciesClose() throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        HierarchyCircuitBreakerService breakerService = requestBreakerService("10mb");
        CircuitBreaker breaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
        withMixedTextReader(reader -> {
            long bitSetBytes = FixedBitSetCost.bytes(reader.maxDoc());
            try (AggregationContext context = newAggregationContext(reader, breakerService, textFieldType)) {
                // With one owning bucket the lookup itself allocates nothing, so the bit set is all that is charged.
                boolean oneOwningBucket = randomBoolean();
                long beforeLookup = breaker.getUsed();
                BackgroundFrequencyForBytes frequencies = backgroundLookup(context, textFieldType, "odd").bytesLookup(
                    context.bigArrays(),
                    oneOwningBucket ? CardinalityUpperBound.ONE : CardinalityUpperBound.MANY
                );
                long beforeFrequencies = breaker.getUsed();

                assertThat(frequencies.freq(new BytesRef("common")), equalTo(5L));
                long charged = breaker.getUsed() - beforeFrequencies;
                assertThat(charged, oneOwningBucket ? equalTo(bitSetBytes) : greaterThanOrEqualTo(bitSetBytes));
                assertThat(frequencies.freq(new BytesRef("even")), equalTo(0L));
                if (oneOwningBucket) {
                    assertThat("the bit set is built once", breaker.getUsed() - beforeFrequencies, equalTo(bitSetBytes));
                }

                frequencies.close();
                assertThat(breaker.getUsed(), equalTo(beforeLookup));
                if (oneOwningBucket) {
                    frequencies.close();
                    assertThat("closing again releases nothing more", breaker.getUsed(), equalTo(beforeLookup));
                }
            }
        });
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A background filter that matches few documents keeps a sparse bit set. More than it takes is reserved while it is filled, and
     * what stays charged until the lookup of frequencies is closed is what it took.
     */
    public void testSparseBackgroundFilterBitSetIsChargedWhatItTakes() throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        HierarchyCircuitBreakerService breakerService = requestBreakerService("10mb");
        CircuitBreaker breaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
        int docs = between(1024, 8192);
        int rareDoc = between(0, docs - 1);
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, newIndexWriterConfig(new StandardAnalyzer()))) {
            for (int i = 0; i < docs; i++) {
                Document doc = new Document();
                doc.add(new Field("text", i == rareDoc ? "common rare" : "common", TextFieldMapper.Defaults.FIELD_TYPE));
                w.addDocument(doc);
            }
            w.forceMerge(1);
            try (DirectoryReader reader = DirectoryReader.open(w)) {
                assertEquals("test expects a single segment", 1, reader.leaves().size());
                SparseFixedBitSet expected = new SparseFixedBitSet(reader.maxDoc());
                expected.set(rareDoc);
                try (AggregationContext context = newAggregationContext(reader, breakerService, textFieldType)) {
                    long beforeLookup = breaker.getUsed();
                    try (
                        BackgroundFrequencyForBytes frequencies = backgroundLookup(context, textFieldType, "rare").bytesLookup(
                            context.bigArrays(),
                            CardinalityUpperBound.ONE
                        )
                    ) {
                        assertThat(frequencies.freq(new BytesRef("common")), equalTo(1L));
                        assertThat(breaker.getUsed() - beforeLookup, equalTo(expected.ramBytesUsed()));
                    }
                    assertThat(breaker.getUsed(), equalTo(beforeLookup));
                }
            }
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** Without a background filter no bit set is kept, so looking up a frequency charges nothing. */
    public void testNoBackgroundFilterChargesNothing() throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        HierarchyCircuitBreakerService breakerService = requestBreakerService("10mb");
        CircuitBreaker breaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
        withMixedTextReader(reader -> {
            try (AggregationContext context = newAggregationContext(reader, breakerService, textFieldType)) {
                long before = breaker.getUsed();
                try (
                    BackgroundFrequencyForBytes frequencies = backgroundLookup(context, textFieldType, null).bytesLookup(
                        context.bigArrays(),
                        CardinalityUpperBound.ONE
                    )
                ) {
                    assertThat(frequencies.freq(new BytesRef("odd")), equalTo(5L));
                    assertThat(breaker.getUsed(), equalTo(before));
                }
            }
        });
    }

    /** A request breaker without room for the bit set rejects it under the label of the background filter and keeps nothing charged. */
    public void testBackgroundFilterBitSetTripsBreaker() throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        withMixedTextReader(reader -> {
            HierarchyCircuitBreakerService breakerService = requestBreakerService((FixedBitSetCost.bytes(reader.maxDoc()) - 1) + "b");
            CircuitBreaker breaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
            try (AggregationContext context = newAggregationContext(reader, breakerService, textFieldType)) {
                try (
                    BackgroundFrequencyForBytes frequencies = backgroundLookup(context, textFieldType, "odd").bytesLookup(
                        context.bigArrays(),
                        CardinalityUpperBound.ONE
                    )
                ) {
                    CircuitBreakingException e = expectThrows(
                        CircuitBreakingException.class,
                        () -> frequencies.freq(new BytesRef("common"))
                    );
                    assertThat(e.getMessage(), containsString("[" + SignificanceLookup.BREAKER_LABEL + "]"));
                    assertThat(breaker.getUsed(), equalTo(0L));
                }
            }
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /**
     * Releasing the background filter's matches drops the bit set and its charge, and keeps the lookup usable: a frequency looked up
     * after it builds the bit set again.
     */
    public void testReleasedBackgroundFilterMatchesAreBuiltAgain() throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        HierarchyCircuitBreakerService breakerService = requestBreakerService("10mb");
        CircuitBreaker breaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
        withMixedTextReader(reader -> {
            long bitSetBytes = FixedBitSetCost.bytes(reader.maxDoc());
            try (AggregationContext context = newAggregationContext(reader, breakerService, textFieldType)) {
                long beforeLookup = breaker.getUsed();
                try (
                    BackgroundFrequencyForBytes frequencies = backgroundLookup(context, textFieldType, "odd").bytesLookup(
                        context.bigArrays(),
                        CardinalityUpperBound.ONE
                    )
                ) {
                    assertThat(frequencies.freq(new BytesRef("common")), equalTo(5L));
                    assertThat(breaker.getUsed() - beforeLookup, equalTo(bitSetBytes));

                    frequencies.releaseBackgroundFilterMatches();
                    assertThat(breaker.getUsed(), equalTo(beforeLookup));
                    frequencies.releaseBackgroundFilterMatches();
                    assertThat("releasing again releases nothing more", breaker.getUsed(), equalTo(beforeLookup));

                    assertThat(frequencies.freq(new BytesRef("common")), equalTo(5L));
                    assertThat(frequencies.freq(new BytesRef("odd")), equalTo(5L));
                    assertThat(breaker.getUsed() - beforeLookup, equalTo(bitSetBytes));
                }
                assertThat(breaker.getUsed(), equalTo(beforeLookup));
            }
        });
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * The background filter runs on a searcher that shares the request circuit breaker of the context's searcher. What the filter's
     * scorer allocates on a segment is charged while its matches are copied into the bit set that is kept, and released once they are,
     * so that only the bit set's charge is left.
     */
    public void testBackgroundFilterScorerIsChargedWhileBuildingBitSet() throws IOException {
        KeywordFieldMapper.KeywordFieldType tagField = keywordField("tag");
        // Points only, so that the background filter is a PointRangeQuery, whose scorer is charged.
        NumberFieldType positionField = new NumberFieldType("position", NumberType.LONG, true, false);
        // What is in use when the bit set is charged, before the bit set itself is.
        List<Long> usedWhenBitSetCharged = new ArrayList<>();
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(10)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (SignificanceLookup.BREAKER_LABEL.equals(label)) {
                    usedWhenBitSetCharged.add(getUsed());
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        int docs = 10_000;
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
            for (int i = 0; i < docs; i++) {
                Document doc = new Document();
                doc.add(new StringField("tag", i % 2 == 0 ? "even" : "odd", Field.Store.NO));
                doc.add(new LongPoint("position", i));
                w.addDocument(doc);
            }
            w.forceMerge(1);
            try (DirectoryReader reader = DirectoryReader.open(w)) {
                try (AggregationContext context = newAggregationContext(reader, requestBreakerService(breaker), tagField, positionField)) {
                    ((ContextIndexSearcher) context.searcher()).setCircuitBreaker(breaker);
                    // Three quarters of the documents, so that the range's scorer keeps a doc id set and the bit set is dense.
                    SignificanceLookup lookup = new SignificanceLookup(
                        context,
                        SamplingContext.NONE,
                        tagField,
                        DocValueFormat.RAW,
                        QueryBuilders.rangeQuery("position").gte(docs / 4)
                    );
                    long before = breaker.getUsed();
                    try (BackgroundFrequencyForBytes frequencies = lookup.bytesLookup(context.bigArrays(), CardinalityUpperBound.ONE)) {
                        assertThat(frequencies.freq(new BytesRef("even")), equalTo(docs * 3L / 8));
                        assertThat(usedWhenBitSetCharged, hasSize(1));
                        assertThat("the scorer is charged while the bit set is built", usedWhenBitSetCharged.get(0), greaterThan(before));
                        assertThat("only the bit set is left", breaker.getUsed() - before, equalTo(FixedBitSetCost.bytes(reader.maxDoc())));
                    }
                    assertThat(breaker.getUsed(), equalTo(before));
                }
            }
        }
    }

    /**
     * Across several segments, what the background filter's scorer charges on a segment is released once that segment's matches are in
     * their bit set, before the next segment is scored. The segments are alike, so that the scorer charges as much on each, and what is
     * in use when a segment's bit set is charged is the bit sets of the segments before it plus one scorer, however many came before.
     */
    public void testBackgroundFilterScorerChargeIsReleasedPerSegment() throws IOException {
        KeywordFieldMapper.KeywordFieldType tagField = keywordField("tag");
        // Points only, so that the background filter is a PointRangeQuery, whose scorer is charged.
        NumberFieldType positionField = new NumberFieldType("position", NumberType.LONG, true, false);
        // What is in use when each segment's bit set is charged, before the bit set itself is.
        List<Long> usedWhenBitSetCharged = new ArrayList<>();
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(10)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (SignificanceLookup.BREAKER_LABEL.equals(label)) {
                    usedWhenBitSetCharged.add(getUsed());
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        int segments = 3;
        int docsPerSegment = 10_000;
        IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, config)) {
            for (int s = 0; s < segments; s++) {
                for (int i = 0; i < docsPerSegment; i++) {
                    Document doc = new Document();
                    doc.add(new StringField("tag", i % 2 == 0 ? "even" : "odd", Field.Store.NO));
                    doc.add(new LongPoint("position", i));
                    w.addDocument(doc);
                }
                w.commit();
            }
            try (DirectoryReader reader = DirectoryReader.open(w)) {
                assertThat(reader.leaves(), hasSize(segments));
                long bitSetBytes = FixedBitSetCost.bytes(docsPerSegment);
                try (AggregationContext context = newAggregationContext(reader, requestBreakerService(breaker), tagField, positionField)) {
                    ((ContextIndexSearcher) context.searcher()).setCircuitBreaker(breaker);
                    // Three quarters of each segment, so that the range's scorer keeps a doc id set and each bit set is dense.
                    SignificanceLookup lookup = new SignificanceLookup(
                        context,
                        SamplingContext.NONE,
                        tagField,
                        DocValueFormat.RAW,
                        QueryBuilders.rangeQuery("position").gte(docsPerSegment / 4)
                    );
                    long before = breaker.getUsed();
                    try (BackgroundFrequencyForBytes frequencies = lookup.bytesLookup(context.bigArrays(), CardinalityUpperBound.ONE)) {
                        assertThat(frequencies.freq(new BytesRef("even")), equalTo(segments * docsPerSegment * 3L / 8));
                        assertThat("a bit set per segment", usedWhenBitSetCharged, hasSize(segments));
                        long firstScorer = usedWhenBitSetCharged.get(0) - before;
                        assertThat("the scorer is charged while the bit set is built", firstScorer, greaterThan(0L));
                        for (int s = 1; s < segments; s++) {
                            long scorer = usedWhenBitSetCharged.get(s) - before - s * bitSetBytes;
                            assertThat("only one segment's scorer is charged when segment [" + s + "] is", scorer, equalTo(firstScorer));
                        }
                        assertThat("only the bit sets are left", breaker.getUsed() - before, equalTo(segments * bitSetBytes));
                    }
                    assertThat(breaker.getUsed(), equalTo(before));
                }
            }
        }
    }

    /**
     * The aggregator releases the background filter's matches once it has looked up the frequencies of its buckets, so that their charge
     * is gone as soon as it is built, ahead of its release.
     */
    public void testBackgroundFilterChargeIsReleasedOnceAggregatorIsBuilt() throws IOException {
        TextFieldType textFieldType = new TextFieldType("text", randomBoolean(), false);
        textFieldType.setFielddata(true);
        // Records what is charged for the background filter's matches, so that the test sees the bit set was built at all.
        AtomicLong chargedForMatches = new AtomicLong();
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(10)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (SignificanceLookup.BREAKER_LABEL.equals(label)) {
                    chargedForMatches.addAndGet(bytes);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        CircuitBreakerService breakerService = requestBreakerService(breaker);
        SignificantTermsAggregationBuilder agg = significantTerms("sig_text").field("text")
            .executionHint(randomExecutionHint())
            .backgroundFilter(QueryBuilders.termQuery("text", "odd"));
        withMixedTextReader(reader -> {
            try (AggregationContext context = newAggregationContext(reader, breakerService, textFieldType)) {
                Aggregator aggregator = createAggregator(agg, context);
                aggregator.preCollection();
                context.searcher()
                    .search(new TermQuery(new Term("text", "even")), singleThreadedCollectorManager(aggregator.asCollector()));
                aggregator.postCollection();
                long beforeBuild = breaker.getUsed();
                SignificantTerms result = (SignificantTerms) aggregator.buildTopLevel();
                assertFalse(result.getBuckets().isEmpty());
                assertThat(chargedForMatches.get(), equalTo(FixedBitSetCost.bytes(reader.maxDoc())));
                assertThat(breaker.getUsed(), equalTo(beforeBuild));
            }
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /**
     * A boolean field's frequencies are looked up as {@code long} terms, but its term query is a {@code TermQuery}, so that they read a
     * terms enum and keep the background filter's bit set like a keyword field does. Releasing it drops its charge, and a frequency
     * looked up afterwards builds it again.
     */
    public void testBooleanFieldReleasesBackgroundFilterMatches() throws IOException {
        BooleanFieldMapper.BooleanFieldType flagField = new BooleanFieldMapper.BooleanFieldType("flag");
        HierarchyCircuitBreakerService breakerService = requestBreakerService("10mb");
        CircuitBreaker breaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
        withBooleanReader(reader -> {
            long bitSetBytes = FixedBitSetCost.bytes(reader.maxDoc());
            try (AggregationContext context = newAggregationContext(reader, breakerService, flagField, keywordField("group"))) {
                // With one owning bucket the lookup itself allocates nothing, so the bit set is all that is charged.
                boolean oneOwningBucket = randomBoolean();
                SignificanceLookup lookup = new SignificanceLookup(
                    context,
                    SamplingContext.NONE,
                    flagField,
                    DocValueFormat.BOOLEAN,
                    QueryBuilders.termQuery("group", "a")
                );
                long beforeLookup = breaker.getUsed();
                try (
                    BackgroundFrequencyForLong frequencies = lookup.longLookup(
                        context.bigArrays(),
                        oneOwningBucket ? CardinalityUpperBound.ONE : CardinalityUpperBound.MANY
                    )
                ) {
                    assertThat(frequencies.freq(1), equalTo(BOOLEAN_DOCS / 4L));
                    long withBitSet = breaker.getUsed();
                    assertThat(withBitSet - beforeLookup, oneOwningBucket ? equalTo(bitSetBytes) : greaterThanOrEqualTo(bitSetBytes));

                    frequencies.releaseBackgroundFilterMatches();
                    assertThat(breaker.getUsed(), equalTo(withBitSet - bitSetBytes));

                    assertThat(frequencies.freq(0), equalTo(BOOLEAN_DOCS / 4L));
                    assertThat(breaker.getUsed(), oneOwningBucket ? equalTo(withBitSet) : greaterThanOrEqualTo(withBitSet));
                }
                assertThat(breaker.getUsed(), equalTo(beforeLookup));
            }
        });
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * {@code significant_terms} on a boolean field runs in {@link NumericTermsAggregator}, which releases the background filter's bit set
     * once it has looked up the frequencies of its buckets, like the aggregators of keyword fields.
     */
    public void testBooleanFieldBackgroundFilterChargeIsReleasedOnceAggregatorIsBuilt() throws IOException {
        BooleanFieldMapper.BooleanFieldType flagField = new BooleanFieldMapper.BooleanFieldType("flag");
        // Records what is charged for the background filter's matches, so that the test sees the bit set was built at all.
        AtomicLong chargedForMatches = new AtomicLong();
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(10)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (SignificanceLookup.BREAKER_LABEL.equals(label)) {
                    chargedForMatches.addAndGet(bytes);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        SignificantTermsAggregationBuilder agg = significantTerms("sig_flag").field("flag")
            .backgroundFilter(QueryBuilders.termQuery("group", "a"));
        withBooleanReader(reader -> {
            try (
                AggregationContext context = newAggregationContext(reader, requestBreakerService(breaker), flagField, keywordField("group"))
            ) {
                Aggregator aggregator = createAggregator(agg, context);
                assertThat(aggregator, instanceOf(NumericTermsAggregator.class));
                aggregator.preCollection();
                context.searcher().search(new TermQuery(new Term("group", "b")), singleThreadedCollectorManager(aggregator.asCollector()));
                aggregator.postCollection();
                long beforeBuild = breaker.getUsed();
                aggregator.buildTopLevel();
                assertThat(chargedForMatches.get(), equalTo(FixedBitSetCost.bytes(reader.maxDoc())));
                assertThat(breaker.getUsed(), equalTo(beforeBuild));
            }
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    private static final int BOOLEAN_DOCS = 100;

    /**
     * Runs {@code test} on a single segment of {@link #BOOLEAN_DOCS} documents with a boolean field {@code flag}, alternating, and a
     * keyword field {@code group}, {@code a} for the first half and {@code b} for the second.
     */
    private void withBooleanReader(CheckedConsumer<DirectoryReader, IOException> test) throws IOException {
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
            for (int i = 0; i < BOOLEAN_DOCS; i++) {
                boolean flag = i % 2 == 0;
                Document doc = new Document();
                doc.add(new StringField("flag", flag ? "T" : "F", Field.Store.NO));
                doc.add(new SortedNumericDocValuesField("flag", flag ? 1 : 0));
                doc.add(new StringField("group", i < BOOLEAN_DOCS / 2 ? "a" : "b", Field.Store.NO));
                w.addDocument(doc);
            }
            w.forceMerge(1);
            try (DirectoryReader reader = DirectoryReader.open(w)) {
                assertEquals("test expects a single segment", 1, reader.leaves().size());
                test.accept(reader);
            }
        }
    }

    private static SignificanceLookup backgroundLookup(AggregationContext context, MappedFieldType fieldType, String backgroundTerm)
        throws IOException {
        QueryBuilder backgroundFilter = backgroundTerm == null ? null : QueryBuilders.termQuery(fieldType.name(), backgroundTerm);
        return new SignificanceLookup(context, SamplingContext.NONE, fieldType, DocValueFormat.RAW, backgroundFilter);
    }

    /** A context that charges the request breaker of {@code breakerService} directly, with nothing preallocated. */
    private AggregationContext newAggregationContext(DirectoryReader reader, CircuitBreakerService breakerService, MappedFieldType... types)
        throws IOException {
        return createAggregationContext(
            reader,
            createIndexSettings(),
            Queries.ALL_DOCS_INSTANCE,
            breakerService,
            0,
            DEFAULT_MAX_BUCKETS,
            false,
            false,
            types
        );
    }

    /** A service whose request breaker is {@code breaker}, for a test that watches what is charged to it. */
    private static CircuitBreakerService requestBreakerService(CircuitBreaker breaker) {
        return new NoneCircuitBreakerService() {
            @Override
            public CircuitBreaker getBreaker(String name) {
                return CircuitBreaker.REQUEST.equals(name) ? breaker : super.getBreaker(name);
            }
        };
    }

    private static HierarchyCircuitBreakerService requestBreakerService(String requestLimit) {
        Settings settings = Settings.builder()
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), requestLimit)
            .put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false)
            .build();
        return new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            settings,
            List.of(),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
    }

    /** Runs {@code test} on a single segment of the documents of {@link #addMixedTextDocs}. */
    private void withMixedTextReader(CheckedConsumer<DirectoryReader, IOException> test) throws IOException {
        IndexWriterConfig indexWriterConfig = newIndexWriterConfig(new StandardAnalyzer());
        indexWriterConfig.setMaxBufferedDocs(100);
        indexWriterConfig.setRAMBufferSizeMB(100); // flush on open to have a single segment
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, indexWriterConfig)) {
            addMixedTextDocs(w);
            try (DirectoryReader reader = DirectoryReader.open(w)) {
                assertEquals("test expects a single segment", 1, reader.leaves().size());
                test.accept(reader);
            }
        }
    }

    public void testAllDocsWithoutStringFieldviaGlobalOrds() throws IOException {
        testAllDocsWithoutStringField("global_ordinals");
    }

    public void testAllDocsWithoutStringFieldViaMap() throws IOException {
        testAllDocsWithoutStringField("map");
    }

    /**
     * Make sure that when the field is mapped but there aren't any values
     * for it we return a properly shaped "empty" result. In particular, the
     * {@link InternalMappedSignificantTerms#getSubsetSize()} needs to be set
     * to the number of matching documents.
     */
    private void testAllDocsWithoutStringField(String executionHint) throws IOException {
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                writer.addDocument(new Document());
                try (DirectoryReader reader = maybeWrapReaderEs(writer.getReader())) {
                    SignificantTermsAggregationBuilder request = new SignificantTermsAggregationBuilder("f").field("f")
                        .executionHint(executionHint);
                    SignificantStringTerms result = searchAndReduce(reader, new AggTestConfig(request, keywordField("f")));
                    assertThat(result.getSubsetSize(), equalTo(1L));
                }
            }
        }
    }

    /**
     * Make sure that when the field is mapped but there aren't any values
     * for it we return a properly shaped "empty" result. In particular, the
     * {@link InternalMappedSignificantTerms#getSubsetSize()} needs to be set
     * to the number of matching documents.
     */
    public void testAllDocsWithoutNumericField() throws IOException {
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                writer.addDocument(new Document());
                try (DirectoryReader reader = maybeWrapReaderEs(writer.getReader())) {
                    SignificantTermsAggregationBuilder request = new SignificantTermsAggregationBuilder("f").field("f");
                    SignificantLongTerms result = searchAndReduce(reader, new AggTestConfig(request, longField("f")));
                    assertThat(result.getSubsetSize(), equalTo(1L));
                }
            }
        }
    }

    public void testSomeDocsWithoutStringFieldviaGlobalOrds() throws IOException {
        testSomeDocsWithoutStringField("global_ordinals");
    }

    public void testSomeDocsWithoutStringFieldViaMap() throws IOException {
        testSomeDocsWithoutStringField("map");
    }

    /**
     * Make sure that when the field a segment doesn't contain the field we
     * still include the count of its matching documents
     * in {@link InternalMappedSignificantTerms#getSubsetSize()}.
     */
    private void testSomeDocsWithoutStringField(String executionHint) throws IOException {
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                Document d = new Document();
                d.add(new SortedDocValuesField("f", new BytesRef("f")));
                writer.addDocument(d);
                writer.flush();
                writer.addDocument(new Document());
                try (DirectoryReader reader = maybeWrapReaderEs(writer.getReader())) {
                    SignificantTermsAggregationBuilder request = new SignificantTermsAggregationBuilder("f").field("f")
                        .executionHint(executionHint);
                    SignificantStringTerms result = searchAndReduce(reader, new AggTestConfig(request, keywordField("f")));
                    assertThat(result.getSubsetSize(), equalTo(2L));
                }
            }
        }
    }

    /**
     * Make sure that when the field a segment doesn't contain the field we
     * still include the count of its matching documents
     * in {@link InternalMappedSignificantTerms#getSubsetSize()}.
     */
    public void testSomeDocsWithoutNumericField() throws IOException {
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                Document d = new Document();
                d.add(new SortedNumericDocValuesField("f", 1));
                writer.addDocument(d);
                writer.addDocument(new Document());
                try (DirectoryReader reader = maybeWrapReaderEs(writer.getReader())) {
                    SignificantTermsAggregationBuilder request = new SignificantTermsAggregationBuilder("f").field("f");
                    SignificantLongTerms result = searchAndReduce(reader, new AggTestConfig(request, longField("f")));
                    assertThat(result.getSubsetSize(), equalTo(2L));
                }
            }
        }
    }

    public void testThreeLayerStringViaGlobalOrds() throws IOException {
        threeLayerStringTestCase("global_ordinals");
    }

    public void testThreeLayerStringViaMap() throws IOException {
        threeLayerStringTestCase("map");
    }

    private void threeLayerStringTestCase(String executionHint) throws IOException {
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                for (int i = 0; i < 10; i++) {
                    for (int j = 0; j < 10; j++) {
                        for (int k = 0; k < 10; k++) {
                            Document d = new Document();
                            d.add(new SortedDocValuesField("i", new BytesRef(Integer.toString(i))));
                            d.add(new SortedDocValuesField("j", new BytesRef(Integer.toString(j))));
                            d.add(new SortedDocValuesField("k", new BytesRef(Integer.toString(k))));
                            writer.addDocument(d);
                        }
                    }
                }
                try (DirectoryReader reader = maybeWrapReaderEs(writer.getReader())) {
                    SignificantTermsAggregationBuilder kRequest = new SignificantTermsAggregationBuilder("k").field("k")
                        .minDocCount(0)
                        .executionHint(executionHint);
                    SignificantTermsAggregationBuilder jRequest = new SignificantTermsAggregationBuilder("j").field("j")
                        .minDocCount(0)
                        .executionHint(executionHint)
                        .subAggregation(kRequest);
                    SignificantTermsAggregationBuilder request = new SignificantTermsAggregationBuilder("i").field("i")
                        .minDocCount(0)
                        .executionHint(executionHint)
                        .subAggregation(jRequest);
                    SignificantStringTerms result = searchAndReduce(
                        reader,
                        new AggTestConfig(request, keywordField("i"), keywordField("j"), keywordField("k"))
                    );
                    assertThat(result.getSubsetSize(), equalTo(1000L));
                    for (int i = 0; i < 10; i++) {
                        SignificantStringTerms.Bucket iBucket = result.getBucketByKey(Integer.toString(i));
                        assertThat(iBucket.getDocCount(), equalTo(100L));
                        SignificantStringTerms jAgg = iBucket.getAggregations().get("j");
                        assertThat(jAgg.getSubsetSize(), equalTo(100L));
                        for (int j = 0; j < 10; j++) {
                            SignificantStringTerms.Bucket jBucket = jAgg.getBucketByKey(Integer.toString(j));
                            assertThat(jBucket.getDocCount(), equalTo(10L));
                            SignificantStringTerms kAgg = jBucket.getAggregations().get("k");
                            assertThat(kAgg.getSubsetSize(), equalTo(10L));
                            for (int k = 0; k < 10; k++) {
                                SignificantStringTerms.Bucket kBucket = kAgg.getBucketByKey(Integer.toString(k));
                                assertThat(jAgg.getSubsetSize(), equalTo(100L));
                                assertThat(kBucket.getDocCount(), equalTo(1L));
                            }
                        }
                    }
                }
            }
        }
    }

    public void testThreeLayerLong() throws IOException {
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                for (int i = 0; i < 10; i++) {
                    for (int j = 0; j < 10; j++) {
                        for (int k = 0; k < 10; k++) {
                            Document d = new Document();
                            d.add(new SortedNumericDocValuesField("i", i));
                            d.add(new SortedNumericDocValuesField("j", j));
                            d.add(new SortedNumericDocValuesField("k", k));
                            writer.addDocument(d);
                        }
                    }
                }
                try (DirectoryReader reader = maybeWrapReaderEs(writer.getReader())) {
                    SignificantTermsAggregationBuilder request = new SignificantTermsAggregationBuilder("i").field("i")
                        .minDocCount(0)
                        .subAggregation(
                            new SignificantTermsAggregationBuilder("j").field("j")
                                .minDocCount(0)
                                .subAggregation(new SignificantTermsAggregationBuilder("k").field("k").minDocCount(0))
                        );
                    SignificantLongTerms result = searchAndReduce(
                        reader,
                        new AggTestConfig(request, longField("i"), longField("j"), longField("k"))
                    );
                    assertThat(result.getSubsetSize(), equalTo(1000L));
                    for (int i = 0; i < 10; i++) {
                        SignificantLongTerms.Bucket iBucket = result.getBucketByKey(Integer.toString(i));
                        assertThat(iBucket.getDocCount(), equalTo(100L));
                        SignificantLongTerms jAgg = iBucket.getAggregations().get("j");
                        assertThat(jAgg.getSubsetSize(), equalTo(100L));
                        for (int j = 0; j < 10; j++) {
                            SignificantLongTerms.Bucket jBucket = jAgg.getBucketByKey(Integer.toString(j));
                            assertThat(jBucket.getDocCount(), equalTo(10L));
                            SignificantLongTerms kAgg = jBucket.getAggregations().get("k");
                            assertThat(kAgg.getSubsetSize(), equalTo(10L));
                            for (int k = 0; k < 10; k++) {
                                SignificantLongTerms.Bucket kBucket = kAgg.getBucketByKey(Integer.toString(k));
                                assertThat(kBucket.getDocCount(), equalTo(1L));
                            }
                        }
                    }
                }
            }
        }
    }

    public void testMatchNoDocsQuery() throws Exception {
        MappedFieldType fieldType = new KeywordFieldMapper.KeywordFieldType("string", randomBoolean(), true, Collections.emptyMap());
        SignificantTermsAggregationBuilder aggregationBuilder = new SignificantTermsAggregationBuilder("_name").field("string");
        CheckedConsumer<RandomIndexWriter, IOException> createIndex = iw -> {
            iw.addDocument(doc(fieldType, "a", "b"));
            iw.addDocument(doc(fieldType, "", "c", "a"));
            iw.addDocument(doc(fieldType, "b", "d"));
            iw.addDocument(doc(fieldType, ""));
        };
        testCase(
            createIndex,
            (SignificantStringTerms result) -> { assertEquals(0, result.getBuckets().size()); },
            new AggTestConfig(aggregationBuilder, fieldType).withQuery(Queries.NO_DOCS_INSTANCE)
        );

        debugTestCase(aggregationBuilder, Queries.NO_DOCS_INSTANCE, createIndex, (result, impl, debug) -> {
            assertEquals(impl, MapStringTermsAggregator.class);
        }, fieldType);
    }

    private void addMixedTextDocs(IndexWriter w) throws IOException {
        for (int i = 0; i < 10; i++) {
            Document doc = new Document();
            StringBuilder text = new StringBuilder("common ");
            if (i % 2 == 0) {
                text.append("odd ");
            } else {
                text.append("even ");
            }

            doc.add(new Field("text", text.toString(), TextFieldMapper.Defaults.FIELD_TYPE));
            String json = Strings.format("""
                { "text" : "%s" }""", text.toString());
            doc.add(new StoredField("_source", new BytesRef(json)));

            w.addDocument(doc);
        }
    }

    private void addManyMixedTextDocs(IndexWriter w) throws IOException {
        for (int i = 0; i < 10_000; i++) {
            Document doc = new Document();
            StringBuilder text = new StringBuilder("common ");
            if (i % 2 == 0) {
                text.append("odd ");
            } else {
                text.append("even ");
            }

            doc.add(new Field("text", text.toString(), TextFieldMapper.Defaults.FIELD_TYPE));
            String json = Strings.format("""
                { "text" : "%s" }""", text.toString());
            doc.add(new StoredField("_source", new BytesRef(json)));

            w.addDocument(doc);
        }
    }

    public String randomExecutionHint() {
        return randomBoolean() ? null : randomFrom(ExecutionMode.values()).toString();
    }

}
