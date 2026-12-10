/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querydsl.query;

import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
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
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Tests that {@link TsidSampleQuery} matches the same docs as {@code TSID_HASH(_tsid, seed) < probability} (see
 * {@link TsidHash}): the docs of the time series whose {@code _tsid} hashes to less than the probability.
 */
public class TsidSampleQueryTests extends ESTestCase {

    /**
     * Indexes time series with many docs each, so that blocks of the doc values skipper hold few time series, and with
     * small probabilities, whole blocks are skipped. The segments are sorted by {@code _tsid}, like time-series indices.
     */
    public void testMatchesSampledTimeSeries() throws IOException {
        doTestMatchesSampledTimeSeries(null);
    }

    /**
     * Like {@link #testMatchesSampledTimeSeries}, with the doc values format of time-series indices. It has its own doc
     * values skipper, and encodes the ordinals of a sorted field as ranges of docs.
     */
    public void testMatchesSampledTimeSeriesWithTimeSeriesDocValuesFormat() throws IOException {
        DocValuesFormat format = randomBoolean()
            ? new ES819TSDBDocValuesFormat(
                between(2, 4096),
                randomFrom(1, 512, Integer.MAX_VALUE),
                randomBoolean(),
                BinaryDVCompressionMode.COMPRESSED_ZSTD_LEVEL_1,
                randomBoolean()
            )
            : new ES95TSDBDocValuesFormat();
        doTestMatchesSampledTimeSeries(format);
    }

    /**
     * Runs the test several times, each time on a new index, sorted like time-series indices, with the given doc values
     * format, or the default one if {@code null}.
     */
    private void doTestMatchesSampledTimeSeries(@Nullable DocValuesFormat format) throws IOException {
        for (int iteration = 0; iteration < 10; iteration++) {
            IndexWriterConfig config = sortedConfig();
            if (format != null) {
                config.setCodec(TestUtil.alwaysDocValuesFormat(format));
            }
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
     * Without index sorting, the docs of a time series are spread out, and the skipper isn't used, but the matches are
     * the same.
     */
    public void testMatchesSampledTimeSeriesWithoutIndexSort() throws IOException {
        List<BytesRef> docTsids = randomDocTsids();
        Collections.shuffle(docTsids, random());
        double probability = randomDouble();
        long seed = randomLong();
        try (Directory directory = index(new IndexWriterConfig(), docTsids, randomBoolean())) {
            assertThat(matchingIds(directory, new TsidSampleQuery(probability, seed)), equalTo(expectedIds(docTsids, probability, seed)));
        }
    }

    /**
     * Builds several scorers for each segment from one weight, some at the same time, like ES|QL does for the slices of
     * a segment, and when a driver resumes on another thread. They share the sampled ordinals of the segment, and each
     * scorer matches the same docs.
     */
    public void testScorersOfSameSegment() throws IOException {
        List<BytesRef> docTsids = randomDocTsids();
        double probability = randomDouble();
        long seed = randomLong();
        Set<Integer> expected = expectedIds(docTsids, probability, seed);
        try (
            Directory directory = index(sortedConfig(), docTsids, randomBoolean());
            DirectoryReader reader = DirectoryReader.open(directory)
        ) {
            IndexSearcher searcher = newSearcher(reader);
            Weight weight = searcher.createWeight(new TsidSampleQuery(probability, seed), ScoreMode.COMPLETE_NO_SCORES, 1);
            startInParallel(between(2, 4), task -> {
                try {
                    for (int i = 0; i < 3; i++) {
                        assertThat(matchingIds(searcher, weight), equalTo(expected));
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
    }

    public void testProbabilityZeroAndOne() throws IOException {
        List<BytesRef> docTsids = randomDocTsids();
        try (Directory directory = index(sortedConfig(), docTsids, randomBoolean())) {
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

    private static IndexWriterConfig sortedConfig() {
        IndexWriterConfig config = new IndexWriterConfig();
        config.setIndexSort(new Sort(new SortField(TimeSeriesIdFieldMapper.NAME, SortField.Type.STRING)));
        return config;
    }

    /**
     * Returns the {@code _tsid} of each doc, of up to 200 random time series with up to 500 docs each, grouped by time series.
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
     * Indexes a doc per {@code _tsid}, with its index in the list as stored {@code id}, in several segments.
     */
    private static Directory index(IndexWriterConfig config, List<BytesRef> docTsids, boolean withSkipper) throws IOException {
        Directory directory = newDirectory();
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            for (int i = 0; i < docTsids.size(); i++) {
                Document doc = new Document();
                doc.add(
                    withSkipper
                        ? SortedDocValuesField.indexedField(TimeSeriesIdFieldMapper.NAME, docTsids.get(i))
                        : new SortedDocValuesField(TimeSeriesIdFieldMapper.NAME, docTsids.get(i))
                );
                doc.add(new StoredField("id", i));
                writer.addDocument(doc);
                if (rarely()) {
                    writer.flush();
                }
            }
        }
        return directory;
    }

    /**
     * Returns the stored {@code id} of each doc that the query matches.
     */
    private static Set<Integer> matchingIds(Directory directory, TsidSampleQuery query) throws IOException {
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
     * Returns the stored {@code id} of each doc that the weight matches, building a new scorer for each segment.
     */
    private static Set<Integer> matchingIds(IndexSearcher searcher, Weight weight) throws IOException {
        StoredFields storedFields = searcher.getIndexReader().storedFields();
        Set<Integer> ids = new HashSet<>();
        for (LeafReaderContext leaf : searcher.getIndexReader().leaves()) {
            ScorerSupplier scorerSupplier = weight.scorerSupplier(leaf);
            if (scorerSupplier == null) {
                continue;
            }
            DocIdSetIterator docs = scorerSupplier.get(Long.MAX_VALUE).iterator();
            for (int doc = docs.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = docs.nextDoc()) {
                ids.add(storedFields.document(leaf.docBase + doc).getField("id").numericValue().intValue());
            }
        }
        return ids;
    }

    /**
     * Returns the stored {@code id} of each doc whose {@code _tsid} hashes to less than the probability.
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
}
