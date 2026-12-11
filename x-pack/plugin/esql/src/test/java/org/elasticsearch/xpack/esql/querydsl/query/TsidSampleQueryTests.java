/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querydsl.query;

import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.IntField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FilterSortedDocValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.codec.tsdb.BinaryDVCompressionMode;
import org.elasticsearch.index.codec.tsdb.es819.ES819TSDBDocValuesFormat;
import org.elasticsearch.index.codec.tsdb.es95.ES95TSDBDocValuesFormat;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.EqualsHashCodeTestUtils;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.TsidHash;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.ToLongFunction;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyArray;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Tests that {@link TsidSampleQuery} matches the same docs as {@code TSID_HASH(_tsid, seed) < probability} (see {@link TsidHash}).
 */
public class TsidSampleQueryTests extends ESTestCase {

    /**
     * Sorted segments with many docs per time series, so small probabilities skip whole blocks.
     */
    public void testMatchesSampledTimeSeries() throws IOException {
        doTestMatchesSampledTimeSeries(null);
    }

    /**
     * Like {@link #testMatchesSampledTimeSeries}, with the ES819 doc values format of time-series indices, which has its
     * own skipper and encodes ordinals as ranges of docs.
     */
    public void testMatchesSampledTimeSeriesWithES819Format() throws IOException {
        doTestMatchesSampledTimeSeries(timeSeriesDocValuesFormat(between(2, 4096)));
    }

    /**
     * Like {@link #testMatchesSampledTimeSeries}, with the ES95 doc values format of time-series indices.
     */
    public void testMatchesSampledTimeSeriesWithES95Format() throws IOException {
        doTestMatchesSampledTimeSeries(new ES95TSDBDocValuesFormat());
    }

    /**
     * Runs the test on several new sorted indices, with the given doc values format, or the default if {@code null}.
     */
    private void doTestMatchesSampledTimeSeries(@Nullable DocValuesFormat format) throws IOException {
        for (int iteration = 0; iteration < 10; iteration++) {
            IndexWriterConfig config = sortedConfig(format);
            List<BytesRef> docTsids = randomDocTsids();
            double probability = randomFrom(0.001, 0.01, 0.1, 0.5, randomDouble());
            long seed = randomLong();
            try (Directory directory = index(config, docTsids, randomBoolean())) {
                assertThat(
                    matchingIds(directory, new TsidSampleQuery(probability, seed)),
                    equalTo(expectedIds(docTsids, probability, seed))
                );
            }
        }
    }

    /**
     * In a conjunction, the query is advanced to any doc, also inside skipped blocks.
     * Small skipper blocks give segments many of them.
     */
    public void testConjunction() throws IOException {
        for (int iteration = 0; iteration < 10; iteration++) {
            IndexWriterConfig config = sortedConfig(timeSeriesDocValuesFormat(between(2, 64)));
            List<BytesRef> docTsids = randomDocTsids();
            double probability = randomFrom(0.01, 0.1, 0.5, randomDouble());
            long seed = randomLong();
            double density = randomFrom(0.001, 0.01, 0.1, 0.5);
            Set<Integer> subset = new HashSet<>();
            for (int i = 0; i < docTsids.size(); i++) {
                if (randomDouble() < density) {
                    subset.add(i);
                }
            }
            Query conjunction = new BooleanQuery.Builder().add(new TsidSampleQuery(probability, seed), BooleanClause.Occur.FILTER)
                .add(IntField.newSetQuery("id", subset.stream().mapToInt(Integer::intValue).toArray()), BooleanClause.Occur.FILTER)
                .build();
            Set<Integer> expected = expectedIds(docTsids, probability, seed);
            expected.retainAll(subset);
            try (Directory directory = index(config, docTsids, true)) {
                assertThat(matchingIds(directory, conjunction), equalTo(expected));
            }
        }
    }

    /**
     * Without index sorting, the skipper isn't used, but the matches are the same. With docs in descending {@code _tsid}
     * order, hashing per block would miss the ordinals of later blocks.
     */
    public void testMatchesSampledTimeSeriesWithoutIndexSort() throws IOException {
        List<BytesRef> docTsids = randomDocTsids();
        if (randomBoolean()) {
            docTsids.sort(Comparator.reverseOrder());
        } else {
            Collections.shuffle(docTsids, random());
        }
        double probability = randomDouble();
        long seed = randomLong();
        IndexWriterConfig config = new IndexWriterConfig();
        config.setCodec(TestUtil.alwaysDocValuesFormat(timeSeriesDocValuesFormat(between(2, 64))));
        // A skipper, which the query must not use without index sorting
        try (Directory directory = index(config, docTsids, true)) {
            assertThat(matchingIds(directory, new TsidSampleQuery(probability, seed)), equalTo(expectedIds(docTsids, probability, seed)));
        }
    }

    /**
     * Several scorers per segment from one weight, some concurrent, like ES|QL slices and drivers resuming on another
     * thread. Each matches the same docs.
     */
    public void testScorersOfSameSegment() throws IOException {
        List<BytesRef> docTsids = randomDocTsids();
        double probability = randomDouble();
        long seed = randomLong();
        Set<Integer> expected = expectedIds(docTsids, probability, seed);
        try (
            Directory directory = index(sortedConfig(null), docTsids, randomBoolean());
            DirectoryReader reader = DirectoryReader.open(directory)
        ) {
            IndexSearcher searcher = newSearcher(reader);
            Weight weight = searcher.createWeight(new TsidSampleQuery(probability, seed), ScoreMode.COMPLETE_NO_SCORES, 1);
            startInParallel(between(2, 4), task -> {
                try {
                    for (int i = 0; i < 3; i++) {
                        assertThat(matchingIds(searcher, weight, leaf -> Long.MAX_VALUE), equalTo(expected));
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
    }

    /**
     * Nothing is hashed for {@code cost()}, nor for a segment where another required clause matches nothing.
     */
    public void testHashesOnlyWhenScorerIsBuilt() throws IOException {
        List<BytesRef> docTsids = randomDocTsids();
        boolean withSkipper = randomBoolean();
        TermsCounts counts = new TermsCounts();
        try (
            Directory directory = index(sortedConfig(null), docTsids, withSkipper);
            DirectoryReader reader = new TermsCountingReader(DirectoryReader.open(directory), counts)
        ) {
            IndexSearcher searcher = new IndexSearcher(reader);
            // A cached clause could have a scorer where it matches nothing
            searcher.setQueryCache(null);
            TsidSampleQuery query = new TsidSampleQuery(1.0, randomLong());

            Query conjunction = new BooleanQuery.Builder().add(query, BooleanClause.Occur.FILTER)
                .add(new TermQuery(new Term("missing", "value")), BooleanClause.Occur.FILTER)
                .build();
            assertThat(searcher.search(conjunction, 10).scoreDocs, emptyArray());
            assertThat(counts.termsEnums.get() + counts.lookups.get(), equalTo(0));

            Weight weight = searcher.createWeight(query, ScoreMode.COMPLETE_NO_SCORES, 1);
            for (LeafReaderContext leaf : reader.leaves()) {
                assertThat(weight.scorerSupplier(leaf).cost(), equalTo((long) leaf.reader().maxDoc()));
            }
            assertThat(counts.termsEnums.get() + counts.lookups.get(), equalTo(0));

            assertThat(matchingIds(searcher, weight, leaf -> Long.MAX_VALUE), hasSize(docTsids.size()));
            if (withSkipper) {
                // Per block: reads the terms forward
                assertThat(counts.termsEnums.get(), equalTo(reader.leaves().size()));
            } else {
                // Per doc: looks up the terms
                assertThat(counts.termsEnums.get(), equalTo(0));
                assertThat(counts.lookups.get(), greaterThanOrEqualTo(reader.leaves().size()));
            }
        }
    }

    /**
     * Sorted segments with a skipper hash per block, unless the lead cost is below the number of time series. Others hash
     * per doc. The matches are the same either way. Each case runs on its own, with the same path expected in all segments.
     */
    public void testHashesPerBlockOrPerDoc() throws IOException {
        double probability = randomDouble();
        long seed = randomLong();
        for (boolean sorted : new boolean[] { true, false }) {
            for (boolean withSkipper : new boolean[] { true, false }) {
                List<BytesRef> docTsids = randomDocTsids();
                if (sorted == false) {
                    Collections.shuffle(docTsids, random());
                }
                Set<Integer> expected = expectedIds(docTsids, probability, seed);
                TermsCounts counts = new TermsCounts();
                try (
                    Directory directory = index(sorted ? sortedConfig(null) : new IndexWriterConfig(), docTsids, withSkipper);
                    DirectoryReader reader = new TermsCountingReader(DirectoryReader.open(directory), counts)
                ) {
                    IndexSearcher searcher = new IndexSearcher(reader);
                    Weight weight = searcher.createWeight(new TsidSampleQuery(probability, seed), ScoreMode.COMPLETE_NO_SCORES, 1);
                    for (boolean selectiveLead : new boolean[] { true, false }) {
                        String scenario = "sorted=" + sorted + ", withSkipper=" + withSkipper + ", selectiveLead=" + selectiveLead;
                        counts.termsEnums.set(0);
                        counts.lookups.set(0);
                        Map<LeafReaderContext, Long> leadCosts = new HashMap<>();
                        for (LeafReaderContext leaf : reader.leaves()) {
                            int valueCount = valueCount(leaf);
                            leadCosts.put(leaf, selectiveLead ? between(0, valueCount - 1) : randomLongBetween(valueCount, Long.MAX_VALUE));
                        }
                        Set<Integer> ids = matchingIds(searcher, weight, leadCosts::get);
                        assertThat(scenario, ids, equalTo(expected));
                        if (sorted && withSkipper && selectiveLead == false) {
                            // Per block: reads the terms forward
                            assertThat(scenario, counts.termsEnums.get(), equalTo(reader.leaves().size()));
                            assertThat(scenario, counts.lookups.get(), equalTo(0));
                        } else {
                            // Per doc: looks up the terms
                            assertThat(scenario, counts.termsEnums.get(), equalTo(0));
                            assertThat(scenario, counts.lookups.get(), greaterThanOrEqualTo(reader.leaves().size()));
                        }
                    }
                }
            }
        }
    }

    /**
     * Hashing per block hashes each {@code _tsid} at most once, also in a conjunction.
     */
    public void testHashesEachTsidAtMostOnce() throws IOException {
        IndexWriterConfig config = sortedConfig(randomBoolean() ? timeSeriesDocValuesFormat(between(2, 64)) : null);
        List<BytesRef> docTsids = randomDocTsids();
        double probability = randomFrom(0.01, 0.1, 0.5, randomDouble());
        long seed = randomLong();
        Set<Integer> expected = expectedIds(docTsids, probability, seed);
        Query query = new TsidSampleQuery(probability, seed);
        if (randomBoolean()) {
            Set<Integer> subset = new HashSet<>();
            for (int i = 0; i < docTsids.size(); i++) {
                if (randomDouble() < 0.5) {
                    subset.add(i);
                }
            }
            expected.retainAll(subset);
            query = new BooleanQuery.Builder().add(query, BooleanClause.Occur.FILTER)
                .add(IntField.newSetQuery("id", subset.stream().mapToInt(Integer::intValue).toArray()), BooleanClause.Occur.FILTER)
                .build();
        }
        TermsCounts counts = new TermsCounts();
        try (
            Directory directory = index(config, docTsids, true);
            DirectoryReader reader = new TermsCountingReader(DirectoryReader.open(directory), counts)
        ) {
            IndexSearcher searcher = new IndexSearcher(reader);
            Set<Integer> ids = new HashSet<>();
            for (ScoreDoc hit : searcher.search(query, Math.max(1, reader.maxDoc())).scoreDocs) {
                ids.add(searcher.storedFields().document(hit.doc).getField("id").numericValue().intValue());
            }
            assertThat(ids, equalTo(expected));
            int valueCount = 0;
            for (LeafReaderContext leaf : reader.leaves()) {
                valueCount += valueCount(leaf);
            }
            assertThat(counts.termReads.get(), lessThanOrEqualTo(valueCount));
        }
    }

    public void testProbabilityZeroAndOne() throws IOException {
        List<BytesRef> docTsids = randomDocTsids();
        try (Directory directory = index(sortedConfig(null), docTsids, randomBoolean())) {
            assertThat(matchingIds(directory, new TsidSampleQuery(0.0, randomLong())), empty());
            assertThat(matchingIds(directory, new TsidSampleQuery(1.0, randomLong())), hasSize(docTsids.size()));
        }
    }

    public void testNoTsid() throws IOException {
        try (Directory directory = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
                for (int i = 0; i < 10; i++) {
                    Document doc = new Document();
                    doc.add(new StoredField("id", i));
                    writer.addDocument(doc);
                }
            }
            assertThat(matchingIds(directory, new TsidSampleQuery(1.0, randomLong())), empty());
        }
    }

    public void testEqualsAndHashCode() {
        EqualsHashCodeTestUtils.checkEqualsAndHashCode(
            new TsidSampleQuery(randomDouble(), randomLong()),
            query -> new TsidSampleQuery(query.probability(), query.seed()),
            query -> randomBoolean()
                ? new TsidSampleQuery(randomValueOtherThan(query.probability(), ESTestCase::randomDouble), query.seed())
                : new TsidSampleQuery(query.probability(), randomValueOtherThan(query.seed(), ESTestCase::randomLong))
        );
    }

    /**
     * The doc values format of time-series indices, with the given skipper block size.
     */
    private static DocValuesFormat timeSeriesDocValuesFormat(int skipIndexIntervalSize) {
        return new ES819TSDBDocValuesFormat(
            skipIndexIntervalSize,
            randomFrom(1, 512, Integer.MAX_VALUE),
            randomBoolean(),
            BinaryDVCompressionMode.COMPRESSED_ZSTD_LEVEL_1,
            randomBoolean()
        );
    }

    /**
     * A config sorted by {@code _tsid}, like time-series indices, with the given doc values format, or the default if
     * {@code null}.
     */
    private static IndexWriterConfig sortedConfig(@Nullable DocValuesFormat format) {
        IndexWriterConfig config = new IndexWriterConfig();
        config.setIndexSort(new Sort(new SortField(TimeSeriesIdFieldMapper.NAME, SortField.Type.STRING)));
        if (format != null) {
            config.setCodec(TestUtil.alwaysDocValuesFormat(format));
        }
        return config;
    }

    /**
     * Returns the {@code _tsid} of each doc: up to 200 random time series, up to 500 docs each, grouped.
     */
    private static List<BytesRef> randomDocTsids() {
        Set<BytesRef> tsids = new HashSet<>();
        int tsidCount = between(1, 200);
        while (tsids.size() < tsidCount) {
            tsids.add(new BytesRef(randomByteArrayOfLength(between(1, 40))));
        }
        int maxDocsPerTsid = between(1, 500);
        List<BytesRef> docTsids = new ArrayList<>();
        for (BytesRef tsid : tsids) {
            int count = between(1, maxDocsPerTsid);
            for (int i = 0; i < count; i++) {
                docTsids.add(tsid);
            }
        }
        return docTsids;
    }

    /**
     * Indexes a doc per {@code _tsid}, with its list index as {@code id}, in up to four segments: large enough for several
     * skipper blocks of 4096 docs.
     */
    private static Directory index(IndexWriterConfig config, List<BytesRef> docTsids, boolean withSkipper) throws IOException {
        Set<Integer> flushes = new HashSet<>();
        for (int i = between(0, 3); i > 0; i--) {
            flushes.add(between(0, docTsids.size() - 1));
        }
        Directory directory = newDirectory();
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            for (int i = 0; i < docTsids.size(); i++) {
                Document doc = new Document();
                doc.add(
                    withSkipper
                        ? SortedDocValuesField.indexedField(TimeSeriesIdFieldMapper.NAME, docTsids.get(i))
                        : new SortedDocValuesField(TimeSeriesIdFieldMapper.NAME, docTsids.get(i))
                );
                doc.add(new IntField("id", i, Field.Store.YES));
                writer.addDocument(doc);
                if (flushes.contains(i)) {
                    writer.flush();
                }
            }
        }
        return directory;
    }

    /**
     * The number of time series in the segment.
     */
    private static int valueCount(LeafReaderContext leaf) throws IOException {
        return leaf.reader().getSortedDocValues(TimeSeriesIdFieldMapper.NAME).getValueCount();
    }

    /**
     * Returns the {@code id}s of the docs that the query matches.
     */
    private static Set<Integer> matchingIds(Directory directory, Query query) throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(directory)) {
            IndexSearcher searcher = newSearcher(reader);
            Set<Integer> ids = new HashSet<>();
            for (ScoreDoc hit : searcher.search(query, Math.max(1, reader.maxDoc())).scoreDocs) {
                ids.add(searcher.storedFields().document(hit.doc).getField("id").numericValue().intValue());
            }
            return ids;
        }
    }

    /**
     * Returns the {@code id}s of the docs that the weight matches, with a new scorer per segment and the given lead cost.
     */
    private static Set<Integer> matchingIds(IndexSearcher searcher, Weight weight, ToLongFunction<LeafReaderContext> leadCost)
        throws IOException {
        StoredFields storedFields = searcher.getIndexReader().storedFields();
        Set<Integer> ids = new HashSet<>();
        for (LeafReaderContext leaf : searcher.getIndexReader().leaves()) {
            ScorerSupplier scorerSupplier = weight.scorerSupplier(leaf);
            if (scorerSupplier == null) {
                continue;
            }
            DocIdSetIterator docs = scorerSupplier.get(leadCost.applyAsLong(leaf)).iterator();
            for (int doc = docs.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = docs.nextDoc()) {
                ids.add(storedFields.document(leaf.docBase + doc).getField("id").numericValue().intValue());
            }
        }
        return ids;
    }

    /**
     * Returns the {@code id}s of the docs whose {@code _tsid} hashes below the probability.
     */
    private static Set<Integer> expectedIds(List<BytesRef> docTsids, double probability, long seed) {
        Set<Integer> ids = new HashSet<>();
        for (int i = 0; i < docTsids.size(); i++) {
            if (TsidHash.process(docTsids.get(i), seed, new MurmurHash3.Hash128()) < probability) {
                ids.add(i);
            }
        }
        return ids;
    }

    /**
     * Counts how the query reads the {@code _tsid} dictionary, which shows how it hashes: hashing per block creates a terms
     * enum ({@code termsEnums}) and reads terms from it ({@code termReads}); hashing per doc looks up terms by ordinal
     * ({@code lookups}).
     */
    private record TermsCounts(AtomicInteger termsEnums, AtomicInteger termReads, AtomicInteger lookups) {
        TermsCounts() {
            this(new AtomicInteger(), new AtomicInteger(), new AtomicInteger());
        }
    }

    /**
     * Counts how the {@code _tsid} terms are read, to show what's hashed and how. A real reader can't tell.
     */
    private static final class TermsCountingReader extends FilterDirectoryReader {
        private final TermsCounts counts;

        TermsCountingReader(DirectoryReader in, TermsCounts counts) throws IOException {
            super(in, new SubReaderWrapper() {
                @Override
                public LeafReader wrap(LeafReader reader) {
                    return new FilterLeafReader(reader) {
                        @Override
                        public SortedDocValues getSortedDocValues(String field) throws IOException {
                            SortedDocValues values = super.getSortedDocValues(field);
                            if (values == null || field.equals(TimeSeriesIdFieldMapper.NAME) == false) {
                                return values;
                            }
                            return new FilterSortedDocValues(values) {
                                @Override
                                public TermsEnum termsEnum() throws IOException {
                                    counts.termsEnums.incrementAndGet();
                                    return new FilterLeafReader.FilterTermsEnum(super.termsEnum()) {
                                        @Override
                                        public BytesRef next() throws IOException {
                                            counts.termReads.incrementAndGet();
                                            return super.next();
                                        }

                                        @Override
                                        public void seekExact(long ord) throws IOException {
                                            counts.termReads.incrementAndGet();
                                            super.seekExact(ord);
                                        }
                                    };
                                }

                                @Override
                                public BytesRef lookupOrd(int ord) throws IOException {
                                    counts.lookups.incrementAndGet();
                                    return super.lookupOrd(ord);
                                }
                            };
                        }

                        @Override
                        public CacheHelper getCoreCacheHelper() {
                            return in.getCoreCacheHelper();
                        }

                        @Override
                        public CacheHelper getReaderCacheHelper() {
                            return null;
                        }
                    };
                }
            });
            this.counts = counts;
        }

        @Override
        protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
            return new TermsCountingReader(in, counts);
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return null;
        }
    }
}
