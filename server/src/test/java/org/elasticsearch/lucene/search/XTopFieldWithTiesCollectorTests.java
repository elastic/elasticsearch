/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.search;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.DoubleDocValuesField;
import org.apache.lucene.document.DoublePoint;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.LatLonDocValuesField;
import org.apache.lucene.document.LatLonPoint;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.geo.GeoEncodingUtils;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.MultiReader;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldComparator;
import org.apache.lucene.search.FieldComparatorSource;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.LeafFieldComparator;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSelector;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopFieldCollectorManager;
import org.apache.lucene.search.TopFieldDocs;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.SloppyMath;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.fielddata.IndexNumericFieldData;
import org.elasticsearch.index.fielddata.fieldcomparator.LongValuesComparatorSource;
import org.elasticsearch.index.fielddata.plain.SortedNumericIndexFieldData;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.search.MultiValueMode;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * Compares {@link XTopFieldWithTiesCollector} with a brute force ranking of the documents. The expected result of a top N
 * with ties is the set of documents that have fewer than N documents strictly better than them.
 */
public class XTopFieldWithTiesCollectorTests extends ESTestCase {

    private enum KeyType {
        LONG,
        DOUBLE,
        STRING,
        GEO
    }

    private record Key(KeyType type, boolean reverse) {}

    /**
     * Searcher that exposes the collection of a query by a single collector, as Lucene removed the method that does it.
     */
    private static final class CollectSearcher extends IndexSearcher {
        CollectSearcher(IndexReader reader) {
            super(reader);
        }

        void collect(Query query, Collector collector) throws IOException {
            Weight weight = createWeight(rewrite(query), collector.scoreMode(), 1f);
            LeafReaderContextPartition[] partitions = getLeafContexts().stream()
                .map(LeafReaderContextPartition::createForEntireSegment)
                .toArray(LeafReaderContextPartition[]::new);
            search(partitions, weight, collector);
        }

        /** The scorer that a segment gets from the query, or null if no document of the segment matches */
        Scorer scorerOf(Query query, LeafReaderContext leaf) throws IOException {
            return createWeight(rewrite(query), ScoreMode.TOP_DOCS, 1f).scorer(leaf);
        }

        int idOf(int doc) throws IOException {
            return storedFields().document(doc).getField("id").numericValue().intValue();
        }
    }

    /**
     * The values of the indexed documents, kept so that the expected ranking doesn't depend on Lucene.
     */
    private static final class Data {
        final int numDocs;
        final long[] longs;
        final boolean[] missing;
        final double[] doubles;
        final String[] strings;
        final int[] points;
        final int[] buckets;
        final double[] pointLat;
        final double[] pointLon;
        final double originLat = randomDoubleBetween(-80, 80, true);
        final double originLon = randomDoubleBetween(-170, 170, true);

        Data(int numDocs, int cardinality, boolean withMissing) {
            this.numDocs = numDocs;
            longs = new long[numDocs];
            missing = new boolean[numDocs];
            doubles = new double[numDocs];
            strings = new String[numDocs];
            points = new int[numDocs];
            buckets = new int[numDocs];
            int numPoints = randomIntBetween(1, cardinality);
            pointLat = new double[numPoints];
            pointLon = new double[numPoints];
            for (int p = 0; p < numPoints; p++) {
                // Quantized like the doc values are, so that the points are exactly as far as the ranking thinks
                pointLat[p] = GeoEncodingUtils.decodeLatitude(GeoEncodingUtils.encodeLatitude(randomDoubleBetween(-80, 80, true)));
                pointLon[p] = GeoEncodingUtils.decodeLongitude(GeoEncodingUtils.encodeLongitude(randomDoubleBetween(-170, 170, true)));
            }
            for (int i = 0; i < numDocs; i++) {
                longs[i] = randomIntBetween(0, cardinality - 1);
                missing[i] = withMissing && randomInt(9) == 0;
                doubles[i] = randomIntBetween(0, cardinality - 1) / 4.0;
                strings[i] = String.format(Locale.ROOT, "s%04d", randomIntBetween(0, cardinality - 1));
                points[i] = randomIntBetween(0, numPoints - 1);
                buckets[i] = randomIntBetween(0, 9);
            }
        }

        long longValue(int doc) {
            return missing[doc] ? Long.MAX_VALUE : longs[doc];
        }

        double distance(int doc) {
            return SloppyMath.haversinSortKey(originLat, originLon, pointLat[points[doc]], pointLon[points[doc]]);
        }

        Document document(int doc) {
            Document document = new Document();
            document.add(new StoredField("id", doc));
            document.add(new IntPoint("bucket", buckets[doc]));
            if (missing[doc] == false) {
                document.add(new NumericDocValuesField("l", longs[doc]));
                document.add(new LongPoint("l", longs[doc]));
            }
            document.add(new DoubleDocValuesField("d", doubles[doc]));
            document.add(new DoublePoint("d", doubles[doc]));
            document.add(new SortedDocValuesField("s", new BytesRef(strings[doc])));
            document.add(new LatLonDocValuesField("g", pointLat[points[doc]], pointLon[points[doc]]));
            document.add(new LatLonPoint("g", pointLat[points[doc]], pointLon[points[doc]]));
            return document;
        }

        SortField sortField(Key key) {
            return switch (key.type()) {
                case LONG -> new SortField("l", SortField.Type.LONG, key.reverse(), Long.MAX_VALUE);
                case DOUBLE -> new SortField("d", SortField.Type.DOUBLE, key.reverse());
                case STRING -> new SortField("s", SortField.Type.STRING, key.reverse());
                case GEO -> LatLonDocValuesField.newDistanceSort("g", originLat, originLon);
            };
        }

        int compare(List<Key> keys, int a, int b) {
            for (Key key : keys) {
                int cmp = switch (key.type()) {
                    case LONG -> Long.compare(longValue(a), longValue(b));
                    case DOUBLE -> Double.compare(doubles[a], doubles[b]);
                    case STRING -> strings[a].compareTo(strings[b]);
                    case GEO -> Double.compare(distance(a), distance(b));
                };
                if (cmp != 0) {
                    return key.reverse() ? -cmp : cmp;
                }
            }
            return 0;
        }
    }

    /**
     * Writes the documents in segments of random sizes, that a no-merge policy keeps apart, in the order of their ids.
     */
    private static Directory index(Data data, Sort indexSort) throws IOException {
        Directory directory = newDirectory();
        IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
        if (indexSort != null) {
            config.setIndexSort(indexSort);
        }
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            // Between about 1 and 20 segments, as many segments of very few documents make the tests slow for no reason
            int segmentSize = randomIntBetween(Math.max(1, data.numDocs / 20), Math.max(1, data.numDocs / randomIntBetween(1, 5)));
            for (int i = 0; i < data.numDocs; i++) {
                writer.addDocument(data.document(i));
                if ((i + 1) % segmentSize == 0) {
                    writer.commit();
                }
            }
        }
        return directory;
    }

    private static List<Key> randomKeys() {
        List<Key> keys = new ArrayList<>();
        for (int i = randomIntBetween(1, 3); i > 0; i--) {
            KeyType type = randomFrom(KeyType.values());
            // The distance sort of Lucene can only be ascending
            keys.add(new Key(type, type != KeyType.GEO && randomBoolean()));
        }
        return keys;
    }

    private static Sort sort(Data data, List<Key> keys) {
        return new Sort(keys.stream().map(data::sortField).toArray(SortField[]::new));
    }

    /**
     * Asserts that {@code docs} are the top {@code numHits} of {@code matching} followed by the documents that tie with the
     * last of them.
     */
    private static void assertTopWithTies(
        CollectSearcher searcher,
        Data data,
        List<Key> keys,
        List<Integer> matching,
        int numHits,
        TopFieldDocs docs
    ) throws IOException {
        List<Integer> ranked = new ArrayList<>(matching);
        ranked.sort((a, b) -> data.compare(keys, a, b));
        Set<Integer> expected = new HashSet<>();
        if (ranked.size() <= numHits) {
            expected.addAll(ranked);
        } else {
            int boundary = ranked.get(numHits - 1);
            for (int doc : ranked) {
                if (data.compare(keys, doc, boundary) <= 0) {
                    expected.add(doc);
                }
            }
        }

        List<Integer> actualIds = new ArrayList<>();
        for (ScoreDoc scoreDoc : docs.scoreDocs) {
            actualIds.add(searcher.idOf(scoreDoc.doc));
        }
        Set<Integer> actual = new HashSet<>(actualIds);
        assertThat("duplicated documents in " + actualIds, actual.size(), equalTo(actualIds.size()));
        assertThat("keys " + keys + " numHits " + numHits, actual, equalTo(expected));

        // The top documents are sorted and the ones after them are equal to the last of them
        int top = Math.min(numHits, ranked.size());
        for (int i = 1; i < top; i++) {
            assertThat(data.compare(keys, actualIds.get(i - 1), actualIds.get(i)) <= 0, equalTo(true));
        }
        for (int i = top; i < actualIds.size(); i++) {
            assertThat(data.compare(keys, actualIds.get(top - 1), actualIds.get(i)), equalTo(0));
            assertThat(((FieldDoc) docs.scoreDocs[i]).fields, equalTo(((FieldDoc) docs.scoreDocs[top - 1]).fields));
        }
    }

    private static List<Integer> matching(Data data, int upperBucket) {
        List<Integer> matching = new ArrayList<>();
        for (int doc = 0; doc < data.numDocs; doc++) {
            if (data.buckets[doc] <= upperBucket) {
                matching.add(doc);
            }
        }
        return matching;
    }

    public void testMatchesBruteForce() throws IOException {
        for (int iteration = 0; iteration < 25; iteration++) {
            int numDocs = rarely() ? randomIntBetween(2000, 6000) : randomIntBetween(1, 600);
            // Mostly few distinct values, so that there are many ties, and sometimes nearly unique ones
            int cardinality = rarely() ? randomIntBetween(100, 2000) : randomIntBetween(1, 12);
            Data data = new Data(numDocs, cardinality, randomBoolean());
            List<Key> keys = randomKeys();
            int numHits = rarely() ? randomIntBetween(1, 300) : randomIntBetween(1, 30);
            int upperBucket = randomIntBetween(2, 9);
            Query query = upperBucket == 9 ? Queries.ALL_DOCS_INSTANCE : IntPoint.newRangeQuery("bucket", 0, upperBucket);

            Directory directory = index(data, null);
            IndexReader reader = DirectoryReader.open(directory);
            try {
                CollectSearcher searcher = new CollectSearcher(reader);
                try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort(data, keys), numHits, breaker())) {
                    searcher.collect(query, collector);
                    assertTopWithTies(searcher, data, keys, matching(data, upperBucket), numHits, collector.topDocs());
                }
            } finally {
                IOUtils.close(reader, directory);
            }
        }
    }

    /**
     * The sort on the {@code l} field that Elasticsearch builds for a long field, with its own comparator, that skips documents
     * with the points of the field or with its skip index.
     */
    private static Sort elasticsearchLongSort(boolean usePoints, boolean reverse) {
        SortedNumericIndexFieldData fieldData = new SortedNumericIndexFieldData(
            "l",
            IndexNumericFieldData.NumericType.LONG,
            CoreValuesSourceType.NUMERIC,
            null,
            usePoints ? IndexType.points(true, true) : IndexType.skippers()
        );
        LongValuesComparatorSource source = new LongValuesComparatorSource(
            fieldData,
            null,
            MultiValueMode.MIN,
            null,
            IndexNumericFieldData.NumericType.LONG
        );
        return new Sort(new SortField("l", source, reverse));
    }

    /**
     * A segment where no document is better than the bottom of a full queue is skipped by the competitive iterator of the
     * comparator, that the comparators build when they get the scorer of the new segment. This checks that the collector hands
     * the scorer over and uses the iterator in the segments after the one that filled the queue.
     */
    public void testASegmentWithoutBetterDocumentsIsSkipped() throws IOException {
        for (int variant = 0; variant < 3; variant++) {
            int worseDocuments = randomIntBetween(3000, 6000);
            Directory directory = newDirectory();
            IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
            try (IndexWriter writer = new IndexWriter(directory, config)) {
                // The first segment has the best values and the second one only worse ones
                for (int i = 0; i < 100 + worseDocuments; i++) {
                    long value = i < 100 ? i : 1_000_000 + i;
                    Document document = new Document();
                    document.add(new StoredField("id", i));
                    if (variant == 1) {
                        document.add(NumericDocValuesField.indexedField("l", value));
                    } else {
                        document.add(new NumericDocValuesField("l", value));
                        document.add(new LongPoint("l", value));
                    }
                    writer.addDocument(document);
                    if (i == 99) {
                        writer.commit();
                    }
                }
            }
            IndexReader reader = DirectoryReader.open(directory);
            try {
                // The stock comparator of Lucene on the points, and the one of Elasticsearch on the skip index and on the points
                Sort sort = variant == 0 ? new Sort(new SortField("l", SortField.Type.LONG)) : elasticsearchLongSort(variant == 2, false);
                CollectSearcher searcher = new CollectSearcher(reader);
                try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, 10, breaker())) {
                    searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                    assertThat(idsOf(searcher, collector.topDocs()), equalTo(Set.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9)));
                    assertThat("variant " + variant, collector.getTotalHits(), lessThan(1000));
                }
            } finally {
                IOUtils.close(reader, directory);
            }
        }
    }

    /**
     * A comparator that keeps the bottom for each segment, as the contract of {@link LeafFieldComparator} allows and Lucene's
     * comparators don't need, fails if the collector doesn't give it the bottom in the segments after the one that fills
     * the queue.
     */
    public void testComparatorThatKeepsTheBottomPerSegment() throws IOException {
        for (int iteration = 0; iteration < 10; iteration++) {
            int numDocs = randomIntBetween(50, 800);
            Data data = new Data(numDocs, randomIntBetween(1, 20), false);
            boolean reverse = randomBoolean();
            Directory directory = index(data, null);
            IndexReader reader = DirectoryReader.open(directory);
            try {
                CollectSearcher searcher = new CollectSearcher(reader);
                int numHits = randomIntBetween(1, 10);
                PerSegmentBottomComparatorSource source = new PerSegmentBottomComparatorSource();
                Sort sort = new Sort(new SortField("l", source, reverse));
                try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, numHits, breaker())) {
                    searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                    assertTopWithTies(
                        searcher,
                        data,
                        List.of(new Key(KeyType.LONG, reverse)),
                        matching(data, 9),
                        numHits,
                        collector.topDocs()
                    );
                    assertThat("the bottom comes after the scorer", source.comparator.bottomBeforeScorer, equalTo(0));
                }
            } finally {
                IOUtils.close(reader, directory);
            }
        }
    }

    /**
     * The segments of a reader can be sorted differently, for instance when it combines several indices. The early
     * termination is decided for each segment, and must not apply to the ones that are not in the order of the sort just
     * because the first one is.
     */
    public void testSegmentsWithDifferentIndexSorts() throws IOException {
        for (int iteration = 0; iteration < 10; iteration++) {
            int numDocs = randomIntBetween(200, 1500);
            Data data = new Data(numDocs, randomIntBetween(2, 400), false);
            Key key = new Key(KeyType.LONG, randomBoolean());
            Sort sort = sort(data, List.of(key));
            // The first half of the documents is in an index that is sorted, the others in one that is not
            int half = numDocs / 2;
            Directory sorted = newDirectory();
            try (
                IndexWriter writer = new IndexWriter(
                    sorted,
                    new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE).setIndexSort(sort)
                )
            ) {
                for (int i = 0; i < half; i++) {
                    writer.addDocument(data.document(i));
                }
            }
            Directory unsorted = newDirectory();
            try (IndexWriter writer = new IndexWriter(unsorted, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
                for (int i = half; i < numDocs; i++) {
                    writer.addDocument(data.document(i));
                }
            }
            // Either of them can come first
            IndexReader sortedReader = DirectoryReader.open(sorted);
            IndexReader unsortedReader = DirectoryReader.open(unsorted);
            MultiReader reader = randomBoolean()
                ? new MultiReader(sortedReader, unsortedReader)
                : new MultiReader(unsortedReader, sortedReader);
            try {
                CollectSearcher searcher = new CollectSearcher(reader);
                int numHits = randomIntBetween(1, 20);
                try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, numHits, breaker())) {
                    searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                    assertTopWithTies(searcher, data, List.of(key), matching(data, 9), numHits, collector.topDocs());
                }
            } finally {
                IOUtils.close(reader, sorted, unsorted);
            }
        }
    }

    /**
     * The breaker can break while {@link XTopFieldWithTiesCollector#topDocs()} accounts the documents of the ties, and the
     * call can be repeated, as nothing was taken from the collector.
     */
    public void testTopDocsCanBeRepeatedAfterTheBreakerBroke() throws IOException {
        Data data = new Data(2000, 1, false);
        Directory directory = index(data, null);
        IndexReader reader = DirectoryReader.open(directory);
        try {
            CollectSearcher searcher = new CollectSearcher(reader);
            Sort sort = sort(data, List.of(new Key(KeyType.LONG, false)));
            // Enough for the ids of the ties, not for the documents that are made of them
            TrackingBreaker breaker = new TrackingBreaker(40_000);
            try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, 3, breaker)) {
                searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                assertThat(collector.tieCount(), equalTo(1997));
                long idsBytes = breaker.used;
                expectThrows(CircuitBreakingException.class, collector::topDocs);
                assertThat("what failed is not accounted", breaker.used, equalTo(idsBytes));
                assertThat(collector.tieCount(), equalTo(1997));

                breaker.limit = Long.MAX_VALUE;
                assertThat(collector.topDocs().scoreDocs.length, equalTo(2000));
                // The ids are released once they are in the documents
                assertThat(collector.tieCount(), equalTo(0));
                assertThat(breaker.used, lessThan(idsBytes + 2000L * 200));
            }
            assertThat(breaker.used, equalTo(0L));
        } finally {
            IOUtils.close(reader, directory);
        }
    }

    /**
     * A segment that comes after the one that filled the queue gets the bottom, as the contract of {@link LeafFieldComparator}
     * wants, also when the documents are collected without giving the segment a scorer first.
     */
    public void testBottomIsSetWithoutAScorer() throws IOException {
        for (int iteration = 0; iteration < 10; iteration++) {
            int numDocs = randomIntBetween(50, 800);
            Data data = new Data(numDocs, randomIntBetween(1, 20), false);
            boolean reverse = randomBoolean();
            Directory directory = index(data, null);
            IndexReader reader = DirectoryReader.open(directory);
            try {
                CollectSearcher searcher = new CollectSearcher(reader);
                int numHits = randomIntBetween(1, 10);
                Sort sort = new Sort(new SortField("l", new PerSegmentBottomComparatorSource(), reverse));
                try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, numHits, breaker())) {
                    for (LeafReaderContext leaf : reader.leaves()) {
                        LeafCollector leafCollector = collector.getLeafCollector(leaf);
                        for (int doc = 0; doc < leaf.reader().maxDoc(); doc++) {
                            leafCollector.collect(doc);
                        }
                    }
                    assertTopWithTies(
                        searcher,
                        data,
                        List.of(new Key(KeyType.LONG, reverse)),
                        matching(data, 9),
                        numHits,
                        collector.topDocs()
                    );
                }
            } finally {
                IOUtils.close(reader, directory);
            }
        }
    }

    /**
     * The comparators of Elasticsearch decide whether a competitive iterator is worth building from the cost of the scorer
     * of the segment, which they only know after {@link LeafCollector#setScorer}. A segment after the one that filled the
     * queue must not get its bottom before that, or the comparators build the iterator blind, and enumerate all the
     * points that are competitive though the query matches few documents and the range is not selective enough.
     */
    public void testPointsAreNotEnumeratedBeforeTheScorer() throws IOException {
        int numHits = 10;
        int competitive = 2000;
        int numDocs = 5000;
        Directory directory = newDirectory();
        IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            // The first segment fills the queue, its bottom is 9
            for (int i = 0; i < 100; i++) {
                writer.addDocument(documentWithPoint(i, i, "other"));
            }
            writer.commit();
            // In the second segment 2000 documents are competitive, a share of the segment that is too big to enumerate
            // for a query that matches 100 documents, and the others are worse
            for (int i = 0; i < numDocs; i++) {
                long value = i < competitive ? i % 10 : 1_000_000 + i;
                writer.addDocument(documentWithPoint(100 + i, value, i % 50 == 0 ? "match" : "other"));
            }
            writer.commit();
        }
        IndexReader reader = DirectoryReader.open(directory);
        try {
            assertThat(reader.leaves().size(), equalTo(2));
            CollectSearcher searcher = new CollectSearcher(reader);
            Query matchesFew = new TermQuery(new Term("tag", "match"));
            try (
                XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(
                    elasticsearchLongSort(true, false),
                    numHits,
                    breaker()
                )
            ) {
                LeafReaderContext first = reader.leaves().get(0);
                LeafCollector firstCollector = collector.getLeafCollector(first);
                firstCollector.setScorer(searcher.scorerOf(Queries.ALL_DOCS_INSTANCE, first));
                for (int doc = 0; doc < first.reader().maxDoc(); doc++) {
                    firstCollector.collect(doc);
                }

                LeafReaderContext second = reader.leaves().get(1);
                LeafCollector secondCollector = collector.getLeafCollector(second);
                secondCollector.setScorer(searcher.scorerOf(matchesFew, second));
                DocIdSetIterator iterator = secondCollector.competitiveIterator();
                assertNotNull(iterator);
                assertThat(
                    "the competitive documents are not enumerated, the iterator still covers the segment",
                    iterator.cost(),
                    equalTo((long) numDocs)
                );
            }
        } finally {
            IOUtils.close(reader, directory);
        }
    }

    private static Document documentWithPoint(int id, long value, String tag) {
        Document document = new Document();
        document.add(new StoredField("id", id));
        document.add(new NumericDocValuesField("l", value));
        document.add(new LongPoint("l", value));
        document.add(new StringField("tag", tag, Field.Store.NO));
        return document;
    }

    public void testGrowingTiesAfterCloseFails() throws IOException {
        Data data = new Data(100, 1, false);
        Directory directory = index(data, null);
        IndexReader reader = DirectoryReader.open(directory);
        try {
            Sort sort = sort(data, List.of(new Key(KeyType.LONG, false)));
            TrackingBreaker breaker = new TrackingBreaker(Long.MAX_VALUE);
            XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, 3, breaker);
            LeafReaderContext leaf = reader.leaves().get(0);
            LeafCollector leafCollector = collector.getLeafCollector(leaf);
            collector.close();
            // The first documents fill the queue and the next ones tie with it, which makes the tie list grow
            Exception e = expectThrows(IllegalStateException.class, () -> {
                for (int doc = 0; doc < leaf.reader().maxDoc(); doc++) {
                    leafCollector.collect(doc);
                }
            });
            assertThat(e.getMessage(), containsString("closed"));
            assertThat("nothing is accounted after the close", breaker.used, equalTo(0L));
        } finally {
            IOUtils.close(reader, directory);
        }
    }

    /**
     * The sorts of ES|QL come from Elasticsearch's own comparators, that skip documents with a skip index or with points and
     * decide what a pruning mode allows to skip. The ties must survive that skipping too, so this uses them for a sort that
     * has enough documents for the skipping to start.
     */
    public void testElasticsearchLongComparator() throws IOException {
        for (boolean usePoints : new boolean[] { false, true }) {
            for (int iteration = 0; iteration < 5; iteration++) {
                int numDocs = randomIntBetween(2000, 4000);
                int cardinality = randomIntBetween(1, 30);
                long[] values = new long[numDocs];
                Directory directory = newDirectory();
                IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
                try (IndexWriter writer = new IndexWriter(directory, config)) {
                    int segmentSize = randomIntBetween(numDocs / 10, numDocs);
                    for (int i = 0; i < numDocs; i++) {
                        values[i] = randomIntBetween(0, cardinality - 1);
                        Document document = new Document();
                        document.add(new StoredField("id", i));
                        if (usePoints) {
                            document.add(new NumericDocValuesField("l", values[i]));
                            document.add(new LongPoint("l", values[i]));
                        } else {
                            document.add(NumericDocValuesField.indexedField("l", values[i]));
                        }
                        writer.addDocument(document);
                        if ((i + 1) % segmentSize == 0) {
                            writer.commit();
                        }
                    }
                }
                IndexReader reader = DirectoryReader.open(directory);
                try {
                    boolean reverse = randomBoolean();
                    Sort sort = elasticsearchLongSort(usePoints, reverse);
                    int numHits = randomIntBetween(1, 30);

                    long[] ranked = values.clone();
                    Arrays.sort(ranked);
                    long boundary = reverse ? ranked[ranked.length - numHits] : ranked[numHits - 1];
                    Set<Integer> expected = new HashSet<>();
                    for (int i = 0; i < numDocs; i++) {
                        if (reverse ? values[i] >= boundary : values[i] <= boundary) {
                            expected.add(i);
                        }
                    }

                    CollectSearcher searcher = new CollectSearcher(reader);
                    try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, numHits, breaker())) {
                        searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                        TopFieldDocs docs = collector.topDocs();
                        assertThat(idsOf(searcher, docs), equalTo(expected));
                    }
                } finally {
                    IOUtils.close(reader, directory);
                }
            }
        }
    }

    public void testSingleKeyAscendingAndDescending() throws IOException {
        // The documents sorted ascending are 1 2 2 2 3 5
        long[] values = new long[] { 3, 1, 2, 2, 2, 5 };
        Data data = new Data(values.length, 1, false);
        System.arraycopy(values, 0, data.longs, 0, values.length);
        Directory directory = index(data, null);
        IndexReader reader = DirectoryReader.open(directory);
        try {
            CollectSearcher searcher = new CollectSearcher(reader);
            Query all = Queries.ALL_DOCS_INSTANCE;
            assertThat(idsOf(searcher, collect(searcher, data, all, false, 1)), equalTo(Set.of(1)));
            assertThat(idsOf(searcher, collect(searcher, data, all, false, 2)), equalTo(Set.of(1, 2, 3, 4)));
            assertThat(idsOf(searcher, collect(searcher, data, all, false, 3)), equalTo(Set.of(1, 2, 3, 4)));
            assertThat(idsOf(searcher, collect(searcher, data, all, false, 4)), equalTo(Set.of(1, 2, 3, 4)));
            assertThat(idsOf(searcher, collect(searcher, data, all, false, 5)), equalTo(Set.of(0, 1, 2, 3, 4)));
            assertThat(idsOf(searcher, collect(searcher, data, all, false, 6)), equalTo(Set.of(0, 1, 2, 3, 4, 5)));
            assertThat(idsOf(searcher, collect(searcher, data, all, false, 100)), equalTo(Set.of(0, 1, 2, 3, 4, 5)));
            // The documents sorted descending are 5 3 2 2 2 1
            assertThat(idsOf(searcher, collect(searcher, data, all, true, 1)), equalTo(Set.of(5)));
            assertThat(idsOf(searcher, collect(searcher, data, all, true, 2)), equalTo(Set.of(0, 5)));
            assertThat(idsOf(searcher, collect(searcher, data, all, true, 3)), equalTo(Set.of(0, 2, 3, 4, 5)));
            assertThat(idsOf(searcher, collect(searcher, data, all, true, 5)), equalTo(Set.of(0, 2, 3, 4, 5)));
            assertThat(idsOf(searcher, collect(searcher, data, all, true, 6)), equalTo(Set.of(0, 1, 2, 3, 4, 5)));
        } finally {
            IOUtils.close(reader, directory);
        }
    }

    private static TopFieldDocs collect(CollectSearcher searcher, Data data, Query query, boolean reverse, int numHits) throws IOException {
        Sort sort = sort(data, List.of(new Key(KeyType.LONG, reverse)));
        try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, numHits, breaker())) {
            searcher.collect(query, collector);
            return collector.topDocs();
        }
    }

    private static Set<Integer> idsOf(CollectSearcher searcher, TopFieldDocs docs) throws IOException {
        Set<Integer> ids = new HashSet<>();
        for (ScoreDoc scoreDoc : docs.scoreDocs) {
            assertTrue("duplicated document", ids.add(searcher.idOf(scoreDoc.doc)));
        }
        return ids;
    }

    public void testUniqueKeysGiveTheSameResultAsTopFieldCollector() throws IOException {
        for (int iteration = 0; iteration < 10; iteration++) {
            int numDocs = randomIntBetween(1, 800);
            Data data = new Data(numDocs, 1, false);
            // Unique keys, in random order, so that there are no ties
            List<Long> keys = new ArrayList<>();
            for (long i = 0; i < numDocs; i++) {
                keys.add(i * 3);
            }
            Collections.shuffle(keys, random());
            for (int i = 0; i < numDocs; i++) {
                data.longs[i] = keys.get(i);
            }
            boolean reverse = randomBoolean();
            Sort sort = sort(data, List.of(new Key(KeyType.LONG, reverse)));
            int numHits = randomIntBetween(1, 100);

            Directory directory = index(data, null);
            IndexReader reader = DirectoryReader.open(directory);
            try {
                CollectSearcher searcher = new CollectSearcher(reader);
                TopFieldDocs expected = searcher.search(Queries.ALL_DOCS_INSTANCE, new TopFieldCollectorManager(sort, numHits, null, 0));
                try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, numHits, breaker())) {
                    searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                    TopFieldDocs actual = collector.topDocs();
                    assertThat(actual.scoreDocs.length, equalTo(expected.scoreDocs.length));
                    for (int i = 0; i < expected.scoreDocs.length; i++) {
                        assertThat(actual.scoreDocs[i].doc, equalTo(expected.scoreDocs[i].doc));
                        assertThat(((FieldDoc) actual.scoreDocs[i]).fields, equalTo(((FieldDoc) expected.scoreDocs[i]).fields));
                    }
                }
            } finally {
                IOUtils.close(reader, directory);
            }
        }
    }

    /**
     * A thread that collects a segment can change in the middle of it, which makes the operators of ES|QL ask for a new
     * leaf collector of the same segment. What was collected must not be affected.
     */
    public void testNewLeafCollectorForTheSameSegment() throws IOException {
        for (int iteration = 0; iteration < 15; iteration++) {
            Data data = new Data(randomIntBetween(1, 600), randomIntBetween(1, 8), randomBoolean());
            List<Key> keys = randomKeys();
            int numHits = randomIntBetween(1, 30);
            Directory directory = index(data, null);
            IndexReader reader = DirectoryReader.open(directory);
            try {
                CollectSearcher searcher = new CollectSearcher(reader);
                try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort(data, keys), numHits, breaker())) {
                    for (LeafReaderContext leaf : reader.leaves()) {
                        LeafCollector leafCollector = collector.getLeafCollector(leaf);
                        for (int doc = 0; doc < leaf.reader().maxDoc(); doc++) {
                            if (randomInt(20) == 0) {
                                leafCollector = collector.getLeafCollector(leaf);
                            }
                            leafCollector.collect(doc);
                        }
                    }
                    assertTopWithTies(searcher, data, keys, matching(data, 9), numHits, collector.topDocs());
                }
            } finally {
                IOUtils.close(reader, directory);
            }
        }
    }

    /**
     * When the index is sorted like the query the collection of a segment stops at the first document that is strictly
     * worse than the last of the top ones, but not before the documents that tie with it.
     */
    public void testIndexSortedLikeTheQuery() throws IOException {
        for (int iteration = 0; iteration < 10; iteration++) {
            boolean reverse = randomBoolean();
            int numDocs = randomIntBetween(2000, 4000);
            Data data = new Data(numDocs, randomIntBetween(300, 1000), false);
            Key key = new Key(KeyType.LONG, reverse);
            int numHits = randomIntBetween(1, 5);
            Directory directory = index(data, sort(data, List.of(key)));
            IndexReader reader = DirectoryReader.open(directory);
            try {
                CollectSearcher searcher = new CollectSearcher(reader);
                try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort(data, List.of(key)), numHits, breaker())) {
                    searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                    TopFieldDocs docs = collector.topDocs();
                    assertTopWithTies(searcher, data, List.of(key), matching(data, 9), numHits, docs);
                    assertThat("early termination", collector.getTotalHits(), lessThan(numDocs / 2));
                }
            } finally {
                IOUtils.close(reader, directory);
            }
        }
    }

    /**
     * Ties of an index sorted like the query must survive the early termination of the segments, and the tie group is big
     * here: one value for all the documents.
     */
    public void testIndexSortedLikeTheQueryWithOneBigGroup() throws IOException {
        Data data = new Data(1000, 1, false);
        Key key = new Key(KeyType.LONG, randomBoolean());
        Directory directory = index(data, sort(data, List.of(key)));
        IndexReader reader = DirectoryReader.open(directory);
        try {
            CollectSearcher searcher = new CollectSearcher(reader);
            try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort(data, List.of(key)), 3, breaker())) {
                searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                assertThat(collector.topDocs().scoreDocs.length, equalTo(1000));
            }
        } finally {
            IOUtils.close(reader, directory);
        }
    }

    public void testCircuitBreakerAccounting() throws IOException {
        // One value for all the documents, so that all but the top ones tie
        Data data = new Data(2000, 1, false);
        Directory directory = index(data, null);
        IndexReader reader = DirectoryReader.open(directory);
        try {
            CollectSearcher searcher = new CollectSearcher(reader);
            Sort sort = sort(data, List.of(new Key(KeyType.LONG, false)));

            TrackingBreaker breaker = new TrackingBreaker(Long.MAX_VALUE);
            try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, 3, breaker)) {
                searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                assertThat(collector.tieCount(), equalTo(1997));
                assertThat(breaker.used, greaterThan(1997L * Integer.BYTES));
                assertThat(collector.topDocs().scoreDocs.length, equalTo(2000));
                assertThat(breaker.used, greaterThan(2000L * Integer.BYTES));
            }
            assertThat("released on close", breaker.used, equalTo(0L));

            TrackingBreaker small = new TrackingBreaker(1024);
            try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, 3, small)) {
                expectThrows(CircuitBreakingException.class, () -> searcher.collect(Queries.ALL_DOCS_INSTANCE, collector));
            }
            assertThat("released on close after breaking", small.used, equalTo(0L));
        } finally {
            IOUtils.close(reader, directory);
        }
    }

    public void testClearedTieGroupsReleaseMemory() throws IOException {
        // 5000 documents of the worst value first, then better ones, one by one, that drop the whole group
        int numDocs = 5000;
        Data data = new Data(numDocs, 1, false);
        for (int i = 0; i < numDocs; i++) {
            data.longs[i] = i < numDocs - 3 ? 1_000_000 : numDocs - i;
        }
        Directory directory = index(data, null);
        IndexReader reader = DirectoryReader.open(directory);
        try {
            CollectSearcher searcher = new CollectSearcher(reader);
            Sort sort = sort(data, List.of(new Key(KeyType.LONG, false)));
            TrackingBreaker breaker = new TrackingBreaker(Long.MAX_VALUE);
            try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, 3, breaker)) {
                searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                // The three better documents are the top and the group of the worst value is gone
                assertThat(collector.tieCount(), equalTo(0));
                assertThat(breaker.used, lessThan(1024L));
                assertThat(collector.topDocs().scoreDocs.length, equalTo(3));
            }
        } finally {
            IOUtils.close(reader, directory);
        }
    }

    /**
     * The documents that were deleted are not collected, so they can't be part of the ties either.
     */
    public void testDeletedDocuments() throws IOException {
        for (int iteration = 0; iteration < 15; iteration++) {
            Data data = new Data(randomIntBetween(50, 800), randomIntBetween(1, 8), randomBoolean());
            List<Key> keys = randomKeys();
            int numHits = randomIntBetween(1, 20);
            int deletedBucket = randomIntBetween(0, 9);
            Directory directory = index(data, null);
            try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
                writer.deleteDocuments(IntPoint.newExactQuery("bucket", deletedBucket));
            }
            List<Integer> live = new ArrayList<>();
            for (int doc = 0; doc < data.numDocs; doc++) {
                if (data.buckets[doc] != deletedBucket) {
                    live.add(doc);
                }
            }
            IndexReader reader = DirectoryReader.open(directory);
            try {
                CollectSearcher searcher = new CollectSearcher(reader);
                try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort(data, keys), numHits, breaker())) {
                    searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                    assertTopWithTies(searcher, data, keys, live, numHits, collector.topDocs());
                }
            } finally {
                IOUtils.close(reader, directory);
            }
        }
    }

    /**
     * The index sort has more keys than the query sort, so the query sort is a prefix of it and the collection of the
     * segments stops early. A tie on the keys of the query sort is not a tie on the ones of the index sort, so the documents
     * of a tie group are contiguous but not in the order of the query sort's remaining keys, and must all be collected.
     */
    public void testIndexSortLongerThanTheQuerySort() throws IOException {
        for (int iteration = 0; iteration < 8; iteration++) {
            int numDocs = randomIntBetween(2000, 4000);
            Data data = new Data(numDocs, randomIntBetween(300, 1000), false);
            Key first = new Key(KeyType.LONG, randomBoolean());
            Key second = new Key(KeyType.STRING, randomBoolean());
            Directory directory = index(data, sort(data, List.of(first, second)));
            IndexReader reader = DirectoryReader.open(directory);
            try {
                CollectSearcher searcher = new CollectSearcher(reader);
                for (List<Key> keys : List.of(List.of(first), List.of(first, second))) {
                    int numHits = randomIntBetween(1, 5);
                    try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort(data, keys), numHits, breaker())) {
                        searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                        assertTopWithTies(searcher, data, keys, matching(data, 9), numHits, collector.topDocs());
                        assertThat("early termination for " + keys, collector.getTotalHits(), lessThan(numDocs / 2));
                    }
                }
            } finally {
                IOUtils.close(reader, directory);
            }
        }
    }

    /**
     * A document with several values is ranked by one of them, the minimum here, and so are the documents it ties with.
     */
    public void testMultiValuedField() throws IOException {
        for (int iteration = 0; iteration < 15; iteration++) {
            int numDocs = randomIntBetween(1, 600);
            int cardinality = randomIntBetween(1, 10);
            long[] minimums = new long[numDocs];
            Directory directory = newDirectory();
            IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
            try (IndexWriter writer = new IndexWriter(directory, config)) {
                int segmentSize = randomIntBetween(Math.max(1, numDocs / 20), Math.max(1, numDocs / randomIntBetween(1, 5)));
                for (int i = 0; i < numDocs; i++) {
                    Document document = new Document();
                    document.add(new StoredField("id", i));
                    long minimum = Long.MAX_VALUE;
                    for (int values = randomIntBetween(1, 3); values > 0; values--) {
                        long value = randomIntBetween(0, cardinality - 1);
                        document.add(new SortedNumericDocValuesField("m", value));
                        minimum = Math.min(minimum, value);
                    }
                    minimums[i] = minimum;
                    writer.addDocument(document);
                    if ((i + 1) % segmentSize == 0) {
                        writer.commit();
                    }
                }
            }
            boolean reverse = randomBoolean();
            Sort sort = new Sort(new SortedNumericSortField("m", SortField.Type.LONG, reverse, SortedNumericSelector.Type.MIN));
            int numHits = randomIntBetween(1, 30);

            long[] ranked = minimums.clone();
            Arrays.sort(ranked);
            Set<Integer> expected = new HashSet<>();
            for (int i = 0; i < numDocs; i++) {
                if (numDocs <= numHits) {
                    expected.add(i);
                } else if (reverse ? minimums[i] >= ranked[numDocs - numHits] : minimums[i] <= ranked[numHits - 1]) {
                    expected.add(i);
                }
            }
            IndexReader reader = DirectoryReader.open(directory);
            try {
                CollectSearcher searcher = new CollectSearcher(reader);
                try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, numHits, breaker())) {
                    searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                    assertThat(idsOf(searcher, collector.topDocs()), equalTo(expected));
                }
            } finally {
                IOUtils.close(reader, directory);
            }
        }
    }

    /**
     * With document blocks only the blocks are sorted, by the value of their parent, so the children, that have no value or
     * an unrelated one, are not in the order of the sort and a later document can still be better. The collection of a
     * segment must not stop at the first document that is worse than the bottom, as it does when the documents come in
     * sort order, even if the sort is the index sort (apache/lucene#16887, that the collector of Lucene had).
     */
    public void testIndexSortWithDocumentBlocks() throws IOException {
        for (int iteration = 0; iteration < 15; iteration++) {
            int numBlocks = randomIntBetween(2, 400);
            int cardinality = randomIntBetween(1, 30);
            SortField sortField = new SortedNumericSortField(
                "ts",
                SortField.Type.LONG,
                false,
                SortedNumericSelector.Type.MIN,
                Long.MAX_VALUE
            );
            // The sort key of each document by id, which is Long.MAX_VALUE for the children that have no value
            List<Long> keys = new ArrayList<>();
            Directory directory = newDirectory();
            IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE)
                .setIndexSort(new Sort(sortField))
                .setParentField("_parent");
            try (IndexWriter writer = new IndexWriter(directory, config)) {
                int blocksPerSegment = randomIntBetween(1, Math.max(1, numBlocks / randomIntBetween(1, 4)));
                for (int block = 0; block < numBlocks; block++) {
                    List<Document> documents = new ArrayList<>();
                    for (int children = randomIntBetween(1, 3); children > 0; children--) {
                        Document child = new Document();
                        child.add(new StoredField("id", keys.size()));
                        if (randomBoolean()) {
                            long value = randomIntBetween(0, cardinality - 1);
                            child.add(new SortedNumericDocValuesField("ts", value));
                            keys.add(value);
                        } else {
                            keys.add(Long.MAX_VALUE);
                        }
                        documents.add(child);
                    }
                    Document parent = new Document();
                    parent.add(new StoredField("id", keys.size()));
                    long value = randomIntBetween(0, cardinality - 1);
                    parent.add(new SortedNumericDocValuesField("ts", value));
                    keys.add(value);
                    documents.add(parent);
                    writer.addDocuments(documents);
                    if ((block + 1) % blocksPerSegment == 0) {
                        writer.commit();
                    }
                }
            }
            int numHits = randomIntBetween(1, 10);
            long[] ranked = keys.stream().mapToLong(Long::longValue).sorted().toArray();
            Set<Integer> expected = new HashSet<>();
            for (int id = 0; id < keys.size(); id++) {
                if (ranked.length <= numHits || keys.get(id) <= ranked[numHits - 1]) {
                    expected.add(id);
                }
            }
            IndexReader reader = DirectoryReader.open(directory);
            try {
                CollectSearcher searcher = new CollectSearcher(reader);
                try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(new Sort(sortField), numHits, breaker())) {
                    searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                    assertThat(idsOf(searcher, collector.topDocs()), equalTo(expected));
                }
            } finally {
                IOUtils.close(reader, directory);
            }
        }
    }

    public void testTopDocsCanBeCalledOnce() throws IOException {
        // One value for all the documents, so that there are ties
        Data data = new Data(100, 1, false);
        Directory directory = index(data, null);
        IndexReader reader = DirectoryReader.open(directory);
        try {
            CollectSearcher searcher = new CollectSearcher(reader);
            Sort sort = sort(data, List.of(new Key(KeyType.LONG, false)));
            try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, 3, breaker())) {
                searcher.collect(Queries.ALL_DOCS_INSTANCE, collector);
                assertThat(collector.topDocs().scoreDocs.length, equalTo(100));
                Exception e = expectThrows(IllegalStateException.class, collector::topDocs);
                assertThat(e.getMessage(), containsString("once"));
            }
        } finally {
            IOUtils.close(reader, directory);
        }
    }

    public void testNothingCollected() {
        Sort sort = new Sort(new SortField("l", SortField.Type.LONG));
        try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, 3, breaker())) {
            TopFieldDocs docs = collector.topDocs();
            assertThat(docs.scoreDocs.length, equalTo(0));
            assertThat(docs.totalHits.value(), equalTo(0L));
            assertThat(collector.tieCount(), equalTo(0));
        }
    }

    public void testRejectsUnsupportedSorts() {
        CircuitBreaker breaker = breaker();
        Exception e = expectThrows(IllegalArgumentException.class, () -> new XTopFieldWithTiesCollector(Sort.RELEVANCE, 3, breaker));
        assertThat(e.getMessage(), containsString("SCORE"));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> new XTopFieldWithTiesCollector(new Sort(new SortField("l", SortField.Type.LONG), SortField.FIELD_SCORE), 3, breaker)
        );
        assertThat(e.getMessage(), containsString("SCORE"));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> new XTopFieldWithTiesCollector(new Sort(new SortField("l", SortField.Type.LONG), SortField.FIELD_DOC), 3, breaker)
        );
        assertThat(e.getMessage(), containsString("DOC"));
        Sort sort = new Sort(new SortField("l", SortField.Type.LONG));
        expectThrows(IllegalArgumentException.class, () -> new XTopFieldWithTiesCollector(sort, 0, breaker));
        expectThrows(IllegalArgumentException.class, () -> new XTopFieldWithTiesCollector(sort, -1, breaker));
        expectThrows(NullPointerException.class, () -> new XTopFieldWithTiesCollector(sort, 1, null));
    }

    public void testScoreModeIsTheOneOfTopFieldCollector() {
        Data data = new Data(1, 1, false);
        for (int i = 0; i < 10; i++) {
            Sort sort = sort(data, randomKeys());
            int numHits = randomIntBetween(1, 50);
            try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, numHits, breaker())) {
                assertThat(collector.scoreMode(), equalTo(new TopFieldCollectorManager(sort, numHits, null, 0).newCollector().scoreMode()));
            }
        }
    }

    public void testTopDocsCanNotBePaged() {
        Sort sort = new Sort(new SortField("l", SortField.Type.LONG));
        try (XTopFieldWithTiesCollector collector = new XTopFieldWithTiesCollector(sort, 3, breaker())) {
            expectThrows(UnsupportedOperationException.class, () -> collector.topDocs(1));
            expectThrows(UnsupportedOperationException.class, () -> collector.topDocs(1, 1));
        }
    }

    /**
     * Sorts the {@code l} field, that documents may not have, like a long sort whose missing value is {@code 0}, with a
     * comparator that is only valid if {@link LeafFieldComparator#setBottom} was called on the comparator of the segment
     * before {@link LeafFieldComparator#compareBottom}. Lucene's comparators don't need it, and a test of the contract needs
     * one that does, so this is the simplest one that does.
     */
    private static final class PerSegmentBottomComparatorSource extends FieldComparatorSource {
        private PerSegmentBottomComparator comparator;

        @Override
        public FieldComparator<?> newComparator(String fieldName, int numHits, Pruning pruning, boolean reversed) {
            comparator = new PerSegmentBottomComparator(fieldName, numHits);
            return comparator;
        }
    }

    private static final class PerSegmentBottomComparator extends FieldComparator<Long> {
        private final String field;
        private final long[] values;
        /** How many times a segment got its bottom before its scorer, which makes the comparators build their iterators blind */
        private int bottomBeforeScorer;

        PerSegmentBottomComparator(String field, int numHits) {
            this.field = field;
            this.values = new long[numHits];
        }

        @Override
        public int compare(int slot1, int slot2) {
            return Long.compare(values[slot1], values[slot2]);
        }

        @Override
        public void setTopValue(Long value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Long value(int slot) {
            return values[slot];
        }

        @Override
        public LeafFieldComparator getLeafComparator(LeafReaderContext context) throws IOException {
            NumericDocValues docValues = DocValues.getNumeric(context.reader(), field);
            return new LeafFieldComparator() {
                private boolean bottomSet;
                private boolean scorerSet;
                private long bottom;

                private long valueOf(int doc) throws IOException {
                    return docValues.advanceExact(doc) ? docValues.longValue() : 0;
                }

                @Override
                public void setBottom(int slot) {
                    if (scorerSet == false) {
                        bottomBeforeScorer++;
                    }
                    bottom = values[slot];
                    bottomSet = true;
                }

                @Override
                public int compareBottom(int doc) throws IOException {
                    assertTrue("compareBottom before setBottom in this segment", bottomSet);
                    return Long.compare(bottom, valueOf(doc));
                }

                @Override
                public int compareTop(int doc) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void copy(int slot, int doc) throws IOException {
                    values[slot] = valueOf(doc);
                }

                @Override
                public void setScorer(Scorable scorer) {
                    scorerSet = true;
                }
            };
        }
    }

    private static CircuitBreaker breaker() {
        return new NoopCircuitBreaker("test");
    }

    /**
     * A breaker that remembers what is accounted on it, which the noop one doesn't, and breaks above a limit.
     */
    private static final class TrackingBreaker extends NoopCircuitBreaker {
        long limit;
        long used;

        TrackingBreaker(long limit) {
            super("tracking");
            this.limit = limit;
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            if (used + bytes > limit) {
                throw new CircuitBreakingException("too much [" + label + "]", used + bytes, limit, CircuitBreaker.Durability.TRANSIENT);
            }
            used += bytes;
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used += bytes;
        }
    }
}
