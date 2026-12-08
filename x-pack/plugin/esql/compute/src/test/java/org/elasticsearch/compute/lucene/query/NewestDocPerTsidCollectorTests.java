/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Rounding;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.IntSupplier;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class NewestDocPerTsidCollectorTests extends ESTestCase {
    private static final String TSID = TimeSeriesIdFieldMapper.NAME;
    private static final String TIMESTAMP = DataStreamTimestampFieldMapper.DEFAULT_PATH;
    private static final String VALUE = "value";
    private static final Sort TIME_SERIES_SORT = new Sort(
        new SortField(TSID, SortField.Type.STRING),
        new SortedNumericSortField(TIMESTAMP, SortField.Type.LONG, true)
    );

    private record Doc(BytesRef tsid, long timestamp, boolean hasValue) {}

    /** A series, and the start of a time bucket of it; {@code 0} without time buckets. */
    private record SeriesBucket(BytesRef tsid, long bucketStart) {}

    /**
     * Searches randomly sized series with random queries, skippers or not, time buckets or not, and checks that each leaf collector
     * forwards at most one document per series or bucket, and that the newest forwarded document of each series or bucket is its
     * newest matching document.
     */
    public void testNewestMatchingDocPerSeries() throws IOException {
        boolean useSkipper = randomBoolean();
        Rounding.Prepared timeBucket = randomBoolean() ? null : fixedTimeBucket(between(1, 20_000));
        // Mostly short series, and a few that span several skipper blocks
        List<Doc> docs = randomDocs(between(1, 100), () -> rarely() ? between(200, 10_000) : between(1, 200));
        try (Directory dir = newDirectory()) {
            IndexWriterConfig config = newIndexWriterConfig().setIndexSort(TIME_SERIES_SORT);
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (Doc doc : docs) {
                    writer.addDocument(document(doc, useSkipper));
                    if (rarely()) {
                        writer.commit();
                    }
                }
            }
            long minTimestamp = between(0, 50_000);
            long maxTimestamp = minTimestamp + between(0, 100_000);
            Query query = switch (between(0, 3)) {
                case 0 -> new MatchAllDocsQuery();
                case 1 -> LongPoint.newRangeQuery(TIMESTAMP, minTimestamp, maxTimestamp);
                case 2 -> new FieldExistsQuery(VALUE);
                case 3 -> new BooleanQuery.Builder().add(
                    LongPoint.newRangeQuery(TIMESTAMP, minTimestamp, maxTimestamp),
                    BooleanClause.Occur.FILTER
                ).add(new FieldExistsQuery(VALUE), BooleanClause.Occur.FILTER).build();
                default -> throw new AssertionError("unexpected query");
            };
            Map<SeriesBucket, Long> expected = new HashMap<>();
            for (Doc doc : docs) {
                if (matches(query, doc, minTimestamp, maxTimestamp)) {
                    expected.merge(seriesBucket(doc, timeBucket), doc.timestamp(), Math::max);
                }
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = newSearcher(reader, false);
                List<List<Doc>> collected = searcher.search(query, new NewestDocPerTsidCollectorManager(timeBucket));
                Map<SeriesBucket, Long> actual = new HashMap<>();
                for (List<Doc> perLeafCollector : collected) {
                    for (int i = 1; i < perLeafCollector.size(); i++) {
                        SeriesBucket previous = seriesBucket(perLeafCollector.get(i - 1), timeBucket);
                        SeriesBucket current = seriesBucket(perLeafCollector.get(i), timeBucket);
                        int tsidOrder = previous.tsid().compareTo(current.tsid());
                        assertTrue(
                            "one document per series or bucket and leaf collector",
                            tsidOrder < 0 || (tsidOrder == 0 && previous.bucketStart() > current.bucketStart())
                        );
                    }
                    for (Doc doc : perLeafCollector) {
                        actual.merge(seriesBucket(doc, timeBucket), doc.timestamp(), Math::max);
                    }
                }
                assertThat(actual, equalTo(expected));
            }
        }
    }

    /**
     * Checks that the competitive iterator jumps over the blocks of the {@code _tsid} skipper that only hold the last collected
     * series, and never past the start of the next series.
     */
    public void testSkipsBlocksOfLastCollectedSeries() throws IOException {
        int numSeries = between(1, 5);
        List<Doc> docs = randomDocs(numSeries, () -> between(3 * 4096, 5 * 4096));
        try (Directory dir = newDirectory()) {
            // The default codec writes a skipper for the _tsid field
            IndexWriterConfig config = newIndexWriterConfig().setIndexSort(TIME_SERIES_SORT).setCodec(TestUtil.getDefaultCodec());
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (Doc doc : docs) {
                    writer.addDocument(document(doc, true));
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                LeafReaderContext leaf = reader.leaves().getFirst();
                int maxDoc = leaf.reader().maxDoc();
                List<Integer> collectedDocs = new ArrayList<>();
                int visited = collectWithCompetitiveIterator(leaf, null, collectedDocs);
                assertThat(collectedDocs, equalTo(firstDocOfEachSeries(leaf, null)));
                // Without skipping, every document would be visited
                assertThat(visited, lessThan(maxDoc / 2));
            }
        }
    }

    /**
     * Checks that with time buckets, the competitive iterator jumps over the blocks of the skippers that only hold the last collected
     * bucket of the last collected series, and never past the start of the next bucket or series.
     */
    public void testSkipsBlocksOfLastCollectedBucket() throws IOException {
        int numSeries = between(1, 3);
        // Timestamps are about ten apart, so each bucket holds about 10,000 documents: more than two skipper blocks
        Rounding.Prepared timeBucket = fixedTimeBucket(100_000);
        List<Doc> docs = randomDocs(numSeries, () -> between(6 * 4096, 8 * 4096));
        try (Directory dir = newDirectory()) {
            // The default codec writes skippers for the _tsid and @timestamp fields
            IndexWriterConfig config = newIndexWriterConfig().setIndexSort(TIME_SERIES_SORT).setCodec(TestUtil.getDefaultCodec());
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (Doc doc : docs) {
                    writer.addDocument(document(doc, true));
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                LeafReaderContext leaf = reader.leaves().getFirst();
                int maxDoc = leaf.reader().maxDoc();
                List<Integer> collectedDocs = new ArrayList<>();
                int visited = collectWithCompetitiveIterator(leaf, timeBucket, collectedDocs);
                assertThat(collectedDocs, equalTo(firstDocOfEachSeries(leaf, timeBucket)));
                // Without skipping, every document would be visited
                assertThat(visited, lessThan(maxDoc / 2));
            }
        }
    }

    /**
     * Drives a collector over every document of {@code leaf} the way Lucene's default bulk scorer does when the query matches every
     * document, adding the documents it forwards to {@code collectedDocs}. Returns how many documents were visited.
     */
    private static int collectWithCompetitiveIterator(LeafReaderContext leaf, Rounding.Prepared timeBucket, List<Integer> collectedDocs)
        throws IOException {
        NewestDocPerTsidCollector collector = new NewestDocPerTsidCollector(new LeafCollector() {
            @Override
            public void setScorer(Scorable scorer) {}

            @Override
            public void collect(int doc) {
                collectedDocs.add(doc);
            }
        }, timeBucket);
        collector.setLeaf(new Object(), leaf);
        DocIdSetIterator competitive = collector.competitiveIterator();
        assertNotNull(competitive);

        DocIdSetIterator all = DocIdSetIterator.all(leaf.reader().maxDoc());
        int visited = 0;
        for (int doc = all.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS;) {
            assertThat(competitive.docID(), lessThanOrEqualTo(doc));
            if (competitive.docID() < doc) {
                int candidate = competitive.advance(doc);
                if (candidate != doc) {
                    assertThat(candidate, greaterThan(doc));
                    doc = all.advance(candidate);
                    continue;
                }
            }
            visited++;
            collector.collect(doc);
            doc = all.nextDoc();
        }
        return visited;
    }

    public void testUnsortedLeavesAreNotFiltered() throws IOException {
        List<Doc> docs = randomDocs(between(1, 5), () -> between(1, 20));
        boolean useSkipper = randomBoolean();
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, newIndexWriterConfig())) {
                for (Doc doc : docs) {
                    writer.addDocument(document(doc, useSkipper));
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = newSearcher(reader, false);
                List<List<Doc>> collected = searcher.search(new MatchAllDocsQuery(), new NewestDocPerTsidCollectorManager(null));
                assertThat(collected.stream().mapToInt(List::size).sum(), equalTo(docs.size()));
            }
        }
    }

    public void testIsSortedNewestFirstPerTsid() {
        assertTrue(NewestDocPerTsidCollector.isSortedNewestFirstPerTsid(TIME_SERIES_SORT));
        assertFalse(NewestDocPerTsidCollector.isSortedNewestFirstPerTsid(null));
        assertFalse(NewestDocPerTsidCollector.isSortedNewestFirstPerTsid(new Sort(new SortField(TSID, SortField.Type.STRING))));
        assertFalse(
            NewestDocPerTsidCollector.isSortedNewestFirstPerTsid(
                new Sort(new SortField(TSID, SortField.Type.STRING), new SortedNumericSortField(TIMESTAMP, SortField.Type.LONG, false))
            )
        );
        assertFalse(
            NewestDocPerTsidCollector.isSortedNewestFirstPerTsid(
                new Sort(new SortField(TSID, SortField.Type.STRING, true), new SortedNumericSortField(TIMESTAMP, SortField.Type.LONG, true))
            )
        );
    }

    /**
     * Random series in random order, each with distinct timestamps.
     */
    private static List<Doc> randomDocs(int numSeries, IntSupplier docsPerSeries) {
        List<Doc> docs = new ArrayList<>();
        for (int s = 0; s < numSeries; s++) {
            BytesRef tsid = new BytesRef(String.format(Locale.ROOT, "tsid-%05d", s));
            int numDocs = docsPerSeries.getAsInt();
            for (int i = 0; i < numDocs; i++) {
                docs.add(new Doc(tsid, i * 10L + between(0, 9), randomDouble() < 0.8));
            }
        }
        Collections.shuffle(docs, random());
        return docs;
    }

    private static Document document(Doc doc, boolean useSkipper) {
        Document document = new Document();
        document.add(useSkipper ? SortedDocValuesField.indexedField(TSID, doc.tsid()) : new SortedDocValuesField(TSID, doc.tsid()));
        document.add(
            useSkipper
                ? SortedNumericDocValuesField.indexedField(TIMESTAMP, doc.timestamp())
                : new SortedNumericDocValuesField(TIMESTAMP, doc.timestamp())
        );
        document.add(new LongPoint(TIMESTAMP, doc.timestamp()));
        if (doc.hasValue()) {
            document.add(new NumericDocValuesField(VALUE, randomLong()));
        }
        return document;
    }

    private static boolean matches(Query query, Doc doc, long minTimestamp, long maxTimestamp) {
        boolean inRange = doc.timestamp() >= minTimestamp && doc.timestamp() <= maxTimestamp;
        return switch (query) {
            case MatchAllDocsQuery ignored -> true;
            case FieldExistsQuery ignored -> doc.hasValue();
            case BooleanQuery ignored -> inRange && doc.hasValue();
            default -> inRange;
        };
    }

    /**
     * The first document of each series, or of each time bucket of each series, of {@code leaf}.
     */
    private static List<Integer> firstDocOfEachSeries(LeafReaderContext leaf, Rounding.Prepared timeBucket) throws IOException {
        List<Integer> firstDocs = new ArrayList<>();
        SortedDocValues tsids = leaf.reader().getSortedDocValues(TSID);
        SortedNumericDocValues timestamps = leaf.reader().getSortedNumericDocValues(TIMESTAMP);
        int lastOrd = -1;
        long lastBucketStart = 0;
        for (int doc = tsids.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = tsids.nextDoc()) {
            assertTrue(timestamps.advanceExact(doc));
            long bucketStart = timeBucket == null ? 0 : timeBucket.round(timestamps.nextValue());
            if (tsids.ordValue() != lastOrd || bucketStart != lastBucketStart) {
                lastOrd = tsids.ordValue();
                lastBucketStart = bucketStart;
                firstDocs.add(doc);
            }
        }
        return firstDocs;
    }

    private static Rounding.Prepared fixedTimeBucket(long millis) {
        return Rounding.builder(TimeValue.timeValueMillis(millis)).build().prepareForUnknown();
    }

    private static SeriesBucket seriesBucket(Doc doc, Rounding.Prepared timeBucket) {
        return new SeriesBucket(doc.tsid(), timeBucket == null ? 0 : timeBucket.round(doc.timestamp()));
    }

    /**
     * Wraps a collector that records the series and timestamp of each document it receives in a {@link NewestDocPerTsidCollector},
     * one per leaf collector, so the test can check what each of them forwarded.
     */
    private static class NewestDocPerTsidCollectorManager implements CollectorManager<Collector, List<List<Doc>>> {
        private final Rounding.Prepared timeBucket;
        private final List<List<Doc>> collected = Collections.synchronizedList(new ArrayList<>());

        NewestDocPerTsidCollectorManager(Rounding.Prepared timeBucket) {
            this.timeBucket = timeBucket;
        }

        @Override
        public Collector newCollector() {
            return new Collector() {
                @Override
                public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
                    List<Doc> docs = new ArrayList<>();
                    collected.add(docs);
                    SortedDocValues tsids = context.reader().getSortedDocValues(TSID);
                    SortedNumericDocValues timestamps = context.reader().getSortedNumericDocValues(TIMESTAMP);
                    NewestDocPerTsidCollector collector = new NewestDocPerTsidCollector(new LeafCollector() {
                        @Override
                        public void setScorer(Scorable scorer) {}

                        @Override
                        public void collect(int doc) throws IOException {
                            assertTrue(tsids.advanceExact(doc));
                            assertTrue(timestamps.advanceExact(doc));
                            docs.add(new Doc(BytesRef.deepCopyOf(tsids.lookupOrd(tsids.ordValue())), timestamps.nextValue(), true));
                        }
                    }, timeBucket);
                    collector.setLeaf(new Object(), context);
                    return collector;
                }

                @Override
                public ScoreMode scoreMode() {
                    return ScoreMode.COMPLETE_NO_SCORES;
                }
            };
        }

        @Override
        public List<List<Doc>> reduce(Collection<Collector> collectors) {
            return collected;
        }
    }
}
