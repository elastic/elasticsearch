/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.comparators;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.FilterCollector;
import org.apache.lucene.search.FilterLeafCollector;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.IndexSortSortedNumericDocValuesRangeQuery;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.TopFieldCollector;
import org.apache.lucene.search.TopFieldCollectorManager;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.index.fielddata.IndexNumericFieldData;
import org.elasticsearch.index.fielddata.fieldcomparator.LongValuesComparatorSource;
import org.elasticsearch.index.fielddata.plain.SortedNumericIndexFieldData;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.lucene.queries.SortFieldRange;
import org.elasticsearch.search.MultiValueMode;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class SkipperPruningTests extends ESTestCase {

    public void testCompetitiveIterator() throws IOException {

        Directory dir = newDirectory();
        Sort indexSort = new Sort(new SortField("hostname", SortField.Type.STRING), new SortField("@timestamp", SortField.Type.LONG, true));
        IndexWriterConfig iwc = new IndexWriterConfig(new MockAnalyzer(random())).setIndexSort(indexSort);
        RandomIndexWriter indexWriter = new RandomIndexWriter(random(), dir, iwc);

        int numDocs = atLeast(1000);
        for (int i = 0; i < numDocs; i++) {
            Document doc = new Document();
            doc.add(SortedDocValuesField.indexedField("hostname", new BytesRef("host1")));
            doc.add(NumericDocValuesField.indexedField("@timestamp", 1_000_000 + i));
            indexWriter.addDocument(doc);
        }

        indexWriter.forceMerge(1);

        IndexReader reader = indexWriter.getReader();

        SortedNumericIndexFieldData fd = new SortedNumericIndexFieldData(
            "@timestamp",
            IndexNumericFieldData.NumericType.LONG,
            CoreValuesSourceType.NUMERIC,
            null,
            IndexType.skippers()
        );
        LongValuesComparatorSource source = new LongValuesComparatorSource(
            fd,
            null,
            MultiValueMode.MAX,
            null,
            IndexNumericFieldData.NumericType.LONG
        );

        var comparator = (XLongComparator) source.newComparator("@timestamp", 1, Pruning.GREATER_THAN_OR_EQUAL_TO, true);
        comparator.queueFull = true;
        comparator.hitsThresholdReached = true;
        comparator.bottom = Long.MAX_VALUE;
        var leafComparator = comparator.getLeafComparator(reader.leaves().getFirst());
        leafComparator.setScorer(null);
        assertThat(leafComparator.competitiveIterator().nextDoc(), equalTo(DocIdSetIterator.NO_MORE_DOCS));

        reader.close();
        indexWriter.close();
        dir.close();
    }

    /**
     * A missing-first {@code @timestamp} sort, which is what {@code @timestamp DESC} now gives, still allows the match-tail shortcut
     * when every document has a {@code @timestamp}.
     */
    public void testMatchTailWithMissingFirstAndNoMissingValues() throws IOException {
        for (boolean usePoints : new boolean[] { false, true }) {
            int numDocs = atLeast(1000);
            assertThat(firstCompetitiveDocOfMatchTail(numDocs, 0, usePoints ? Indexing.POINTS : Indexing.SKIPPER), equalTo(numDocs - 2));
        }
    }

    /**
     * With a missing-first sort the shortcut is only taken when no document lacks a {@code @timestamp}, so otherwise the regular
     * competitive iterator is used.
     */
    public void testMatchTailWithMissingFirstAndMissingValues() throws IOException {
        for (boolean usePoints : new boolean[] { false, true }) {
            int numDocs = atLeast(1000);
            int numMissing = between(1, 10);
            int first = firstCompetitiveDocOfMatchTail(numDocs, numMissing, usePoints ? Indexing.POINTS : Indexing.SKIPPER);
            assertThat(first, not(equalTo(numDocs + numMissing - 2)));
        }
    }

    /**
     * Without a skipper or points there is no cheap way to tell that every document has a {@code @timestamp}, so a missing-first
     * sort conservatively skips the shortcut, and so any competitive iterator, even though no document is missing the field.
     */
    public void testMatchTailWithMissingFirstAndNoSkipperOrPoints() throws IOException {
        int numDocs = atLeast(1000);
        assertThat(firstCompetitiveDocOfMatchTail(numDocs, 0, Indexing.NONE), equalTo(NO_COMPETITIVE_ITERATOR));
    }

    /**
     * The queue is full after the first segment, whose timestamps are the smallest. The second segment then has no competitive
     * document, so only the tail can set the bottom again. The collector must still read only the tail of that segment.
     */
    public void testMatchTailOnSegmentAfterQueueIsFull() throws IOException {
        int numHits = between(1, 10);
        int numDocsPerSegment = atLeast(1000);
        try (Directory dir = newDirectory()) {
            SortField timestampSort = new SortField("@timestamp", SortField.Type.LONG, true);
            IndexWriterConfig iwc = new IndexWriterConfig(new MockAnalyzer(random())).setIndexSort(new Sort(timestampSort))
                .setMergePolicy(NoMergePolicy.INSTANCE);
            try (IndexWriter indexWriter = new IndexWriter(dir, iwc)) {
                for (int segment = 0; segment < 2; segment++) {
                    for (int i = 0; i < numDocsPerSegment; i++) {
                        Document doc = new Document();
                        doc.add(NumericDocValuesField.indexedField("@timestamp", 1_000_000L * (segment + 1) + i));
                        indexWriter.addDocument(doc);
                    }
                    indexWriter.commit();
                }
            }
            try (IndexReader reader = DirectoryReader.open(dir)) {
                assertThat(reader.leaves().size(), equalTo(2));
                SortedNumericIndexFieldData fd = new SortedNumericIndexFieldData(
                    "@timestamp",
                    IndexNumericFieldData.NumericType.LONG,
                    CoreValuesSourceType.NUMERIC,
                    null,
                    IndexType.skippers()
                );
                LongValuesComparatorSource source = new LongValuesComparatorSource(
                    fd,
                    null,
                    MultiValueMode.MIN,
                    null,
                    IndexNumericFieldData.NumericType.LONG
                );
                source.setMatchTailQuery();
                Sort sort = new Sort(new SortField("@timestamp", source, false));
                TopFieldCollector collector = new TopFieldCollectorManager(sort, numHits, null, 0).newCollector();
                int[] collectedPerLeaf = new int[2];
                searchAllDocs(new IndexSearcher(reader), collector, collectedPerLeaf);
                assertThat(collector.topDocs().scoreDocs.length, equalTo(numHits));
                assertThat(collectedPerLeaf[1], lessThanOrEqualTo(numHits + 1));
                // The tail is set before any hit, so the first segment also reads only its tail
                assertThat(collectedPerLeaf[0], lessThanOrEqualTo(numHits + 1));
            }
        }
    }

    /**
     * A match-all query on a segment of at least 2048 documents gets a dense bulk scorer, which can collect the whole segment in
     * one call. The tail must be set before that call, because an update during collection comes too late. The hits threshold is
     * the one that {@code _search} uses when it counts a match-all query without the collector, or the one of ES|QL.
     */
    public void testMatchTailOnLargeSegment() throws IOException {
        int numHits = between(1, 10);
        int numDocs = between(2048, 5000);
        try (Directory dir = newDirectory()) {
            SortField timestampSort = new SortField("@timestamp", SortField.Type.LONG, true);
            IndexWriterConfig iwc = new IndexWriterConfig(new MockAnalyzer(random())).setIndexSort(new Sort(timestampSort))
                .setMergePolicy(NoMergePolicy.INSTANCE);
            try (IndexWriter indexWriter = new IndexWriter(dir, iwc)) {
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    doc.add(NumericDocValuesField.indexedField("@timestamp", 1_000_000L + i));
                    indexWriter.addDocument(doc);
                }
                indexWriter.commit();
            }
            try (IndexReader reader = DirectoryReader.open(dir)) {
                assertThat(reader.leaves().size(), equalTo(1));
                SortedNumericIndexFieldData fd = new SortedNumericIndexFieldData(
                    "@timestamp",
                    IndexNumericFieldData.NumericType.LONG,
                    CoreValuesSourceType.NUMERIC,
                    null,
                    IndexType.skippers()
                );
                LongValuesComparatorSource source = new LongValuesComparatorSource(
                    fd,
                    null,
                    MultiValueMode.MIN,
                    null,
                    IndexNumericFieldData.NumericType.LONG
                );
                source.setMatchTailQuery();
                Sort sort = new Sort(new SortField("@timestamp", source, false));
                TopFieldCollector collector = new TopFieldCollectorManager(sort, numHits, null, between(0, 1)).newCollector();
                int[] collectedPerLeaf = new int[1];
                searchAllDocs(new IndexSearcher(reader), collector, collectedPerLeaf);
                ScoreDoc[] hits = collector.topDocs().scoreDocs;
                assertThat(hits.length, equalTo(numHits));
                for (int i = 0; i < numHits; i++) {
                    assertThat(((FieldDoc) hits[i]).fields[0], equalTo(1_000_000L + i));
                }
                assertThat(collectedPerLeaf[0], lessThanOrEqualTo(numHits + 1));
            }
        }
    }

    public void testNumericHostNameBeforeTimestamp() throws IOException {
        int numHits = between(1, 5);
        int perHost = numHits + between(2, 10);
        try (Directory dir = newDirectory()) {
            Sort indexSort = new Sort(
                new SortedNumericSortField("host.name", SortField.Type.LONG, false),
                new SortField("@timestamp", SortField.Type.LONG, true)
            );
            IndexWriterConfig iwc = new IndexWriterConfig(new MockAnalyzer(random())).setIndexSort(indexSort)
                .setMergePolicy(NoMergePolicy.INSTANCE);
            try (IndexWriter indexWriter = new IndexWriter(dir, iwc)) {
                for (int host = 0; host < 2; host++) {
                    for (int i = 0; i < perHost; i++) {
                        Document doc = new Document();
                        doc.add(new SortedNumericDocValuesField("host.name", host));
                        // The first host has the smallest timestamps
                        doc.add(NumericDocValuesField.indexedField("@timestamp", 1_000_000L * host + i));
                        indexWriter.addDocument(doc);
                    }
                }
                indexWriter.commit();
            }
            try (IndexReader reader = DirectoryReader.open(dir)) {
                assertThat(reader.leaves().size(), equalTo(1));
                SortedNumericIndexFieldData fd = new SortedNumericIndexFieldData(
                    "@timestamp",
                    IndexNumericFieldData.NumericType.LONG,
                    CoreValuesSourceType.NUMERIC,
                    null,
                    IndexType.skippers()
                );
                LongValuesComparatorSource source = new LongValuesComparatorSource(
                    fd,
                    null,
                    MultiValueMode.MIN,
                    null,
                    IndexNumericFieldData.NumericType.LONG
                );
                source.setMatchTailQuery();
                Sort sort = new Sort(new SortField("@timestamp", source, false));
                TopFieldCollector collector = new TopFieldCollectorManager(sort, numHits, null, between(0, 1)).newCollector();
                searchAllDocs(new IndexSearcher(reader), collector, new int[1]);
                ScoreDoc[] hits = collector.topDocs().scoreDocs;
                assertThat(hits.length, equalTo(numHits));
                for (int i = 0; i < numHits; i++) {
                    assertThat(((FieldDoc) hits[i]).fields[0], equalTo((long) i));
                }
            }
        }
    }

    /** The skipper of a numeric field has one block for this many documents. */
    private static final int SKIPPER_BLOCK = 4096;

    public void testMatchTailWithRange() throws IOException {
        assertMatchTailWithRange(true, true);
    }

    /** No document of the segment is in the range, so the tail is empty. */
    public void testMatchTailWithRangeThatNoDocumentIsIn() throws IOException {
        int numDocs = between(2 * SKIPPER_BLOCK, 4 * SKIPPER_BLOCK);
        try (Directory dir = newDirectory()) {
            SortField timestampSort = new SortField("@timestamp", SortField.Type.LONG, true);
            IndexWriterConfig iwc = new IndexWriterConfig(new MockAnalyzer(random())).setIndexSort(new Sort(timestampSort))
                .setMergePolicy(NoMergePolicy.INSTANCE);
            try (IndexWriter indexWriter = new IndexWriter(dir, iwc)) {
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    doc.add(NumericDocValuesField.indexedField("@timestamp", 1_000L + i));
                    indexWriter.addDocument(doc);
                }
                indexWriter.commit();
            }
            // Above all the values, or below all of them, or between the lower and upper bound the wrong way around
            long[][] ranges = { { 100_000, 200_000 }, { 0, 500 }, { 5_000, 4_000 } };
            long[] range = ranges[between(0, ranges.length - 1)];
            try (IndexReader reader = DirectoryReader.open(dir)) {
                SortedNumericIndexFieldData fd = new SortedNumericIndexFieldData(
                    "@timestamp",
                    IndexNumericFieldData.NumericType.LONG,
                    CoreValuesSourceType.NUMERIC,
                    null,
                    IndexType.skippers()
                );
                LongValuesComparatorSource source = new LongValuesComparatorSource(
                    fd,
                    null,
                    MultiValueMode.MIN,
                    null,
                    IndexNumericFieldData.NumericType.LONG
                );
                source.setMatchTailQuery(new SortFieldRange(range[0], range[1]));
                Sort sort = new Sort(new SortField("@timestamp", source, false));
                TopFieldCollector collector = new TopFieldCollectorManager(sort, between(1, 10), null, 0).newCollector();
                int[] collectedPerLeaf = new int[1];
                Query fallback = NumericDocValuesField.newSlowRangeQuery("@timestamp", range[0], range[1]);
                search(new IndexSearcher(reader), fallback, collector, collectedPerLeaf);
                assertThat(collector.topDocs().scoreDocs.length, equalTo(0));
                assertThat(collectedPerLeaf[0], equalTo(0));
            }
        }
    }

    /** Without a skipper the end of the range cannot be found, so the segment uses the normal sort. */
    public void testMatchTailWithRangeWithoutSkipper() throws IOException {
        assertMatchTailWithRange(false, true);
    }

    /**
     * The collector counts hits up to a threshold, so that it can say that there are at least that many. The tail starts only after
     * it has counted them, and the total is still right.
     */
    public void testMatchTailWithRangeAfterTheHitsThreshold() throws IOException {
        assertMatchTailWithRange(true, false);
    }

    /**
     * The index is sorted by descending {@code @timestamp}, and the query is a range on it. The matching documents are one range of
     * each segment, and the oldest ones are at the end of that range, not at the end of the segment. Some documents are deleted, and
     * several have the same timestamp, which may be a bound of the range.
     */
    private void assertMatchTailWithRange(boolean skipper, boolean startBeforeFirstHit) throws IOException {
        int numHits = between(1, 10);
        int numSegments = between(1, 3);
        try (Directory dir = newDirectory()) {
            SortField timestampSort = new SortField("@timestamp", SortField.Type.LONG, true);
            IndexWriterConfig iwc = new IndexWriterConfig(new MockAnalyzer(random())).setIndexSort(new Sort(timestampSort))
                .setMergePolicy(NoMergePolicy.INSTANCE);
            List<Long> liveValues = new ArrayList<>();
            int[] deletedPerSegment = new int[numSegments];
            long maxValue = 0;
            try (IndexWriter indexWriter = new IndexWriter(dir, iwc)) {
                for (int segment = 0; segment < numSegments; segment++) {
                    int numDocs = between(2 * SKIPPER_BLOCK, 12 * SKIPPER_BLOCK);
                    maxValue = Math.max(maxValue, numDocs);
                    long[] values = new long[numDocs];
                    for (int i = 0; i < numDocs; i++) {
                        values[i] = between(0, numDocs);
                        Document doc = new Document();
                        doc.add(
                            skipper
                                ? NumericDocValuesField.indexedField("@timestamp", values[i])
                                : new NumericDocValuesField("@timestamp", values[i])
                        );
                        doc.add(new StringField("id", segment + ":" + i, Field.Store.NO));
                        indexWriter.addDocument(doc);
                    }
                    for (int i = 0; i < numDocs; i++) {
                        if (randomInt(9) == 0) {
                            indexWriter.deleteDocuments(new Term("id", segment + ":" + i));
                            deletedPerSegment[segment]++;
                        } else {
                            liveValues.add(values[i]);
                        }
                    }
                    indexWriter.commit();
                }
            }
            // Some ranges have only one bound, and some match nothing
            long lower = randomBoolean() ? Long.MIN_VALUE : randomLongBetween(-5, maxValue + 5);
            long upper = randomBoolean() ? Long.MAX_VALUE : randomLongBetween(Math.max(lower, -5) - (rarely() ? 5 : 0), maxValue + 5);
            try (IndexReader reader = DirectoryReader.open(dir)) {
                assertThat(reader.leaves().size(), equalTo(numSegments));
                SortedNumericIndexFieldData fd = new SortedNumericIndexFieldData(
                    "@timestamp",
                    IndexNumericFieldData.NumericType.LONG,
                    CoreValuesSourceType.NUMERIC,
                    null,
                    skipper ? IndexType.skippers() : IndexType.NONE
                );
                LongValuesComparatorSource source = new LongValuesComparatorSource(
                    fd,
                    null,
                    MultiValueMode.MIN,
                    null,
                    IndexNumericFieldData.NumericType.LONG
                );
                source.setMatchTailQuery(new SortFieldRange(lower, upper), startBeforeFirstHit);
                Sort sort = new Sort(new SortField("@timestamp", source, false));
                int hitsThreshold = startBeforeFirstHit ? between(0, 1) : between(100, 3000);
                TopFieldCollector collector = new TopFieldCollectorManager(sort, numHits, null, hitsThreshold).newCollector();
                int[] collectedPerLeaf = new int[numSegments];
                // The query of a date field is the range on doc values in a query that uses the index sort, as the sort field is the
                // primary one. Its scorer is a plain range of documents. Lucene does not skip the documents of a scorer of the other
                // kind, which checks the values block by block, so only the first kind makes the collector read fewer documents.
                Query fallback = NumericDocValuesField.newSlowRangeQuery("@timestamp", lower, upper);
                boolean usesIndexSort = skipper && randomBoolean();
                Query query = usesIndexSort
                    ? new IndexSortSortedNumericDocValuesRangeQuery("@timestamp", lower, upper, fallback)
                    : fallback;
                search(new IndexSearcher(reader), query, collector, collectedPerLeaf);

                List<Long> expected = liveValues.stream().filter(v -> v >= lower && v <= upper).sorted().limit(numHits).toList();
                ScoreDoc[] hits = collector.topDocs().scoreDocs;
                List<Long> actual = new ArrayList<>();
                for (ScoreDoc hit : hits) {
                    actual.add((Long) ((FieldDoc) hit).fields[0]);
                }
                assertThat("range [" + lower + ", " + upper + "]", actual, equalTo(expected));
                if (startBeforeFirstHit == false) {
                    // The total is exact, or it says that there are at least as many hits as the threshold
                    long matching = liveValues.stream().filter(v -> v >= lower && v <= upper).count();
                    TotalHits totalHits = collector.topDocs().totalHits;
                    if (totalHits.relation() == TotalHits.Relation.EQUAL_TO) {
                        assertThat(totalHits.value(), equalTo(matching));
                    } else {
                        assertThat(totalHits.value(), greaterThanOrEqualTo((long) hitsThreshold));
                        assertThat(totalHits.value(), lessThanOrEqualTo(matching));
                    }
                }
                if (usesIndexSort) {
                    for (int segment = 0; segment < numSegments; segment++) {
                        // The oldest documents, the slack for the deleted ones, and the block of the bound that only some documents match.
                        // Before the first hit the collector has counted none, so it may have counted the threshold, in one segment.
                        int counted = startBeforeFirstHit ? 0 : hitsThreshold;
                        assertThat(
                            "segment " + segment + " of range [" + lower + ", " + upper + "]",
                            collectedPerLeaf[segment],
                            lessThanOrEqualTo(counted + numHits + 1 + deletedPerSegment[segment] + 3 * SKIPPER_BLOCK)
                        );
                    }
                }
            }
        }
    }

    /** Searches with one collector, because the test reads that collector afterwards. The searcher has no executor, so it has one slice. */
    private static void searchAllDocs(IndexSearcher searcher, Collector collector, int[] collectedPerLeaf) throws IOException {
        search(searcher, Queries.ALL_DOCS_INSTANCE, collector, collectedPerLeaf);
    }

    private static void search(IndexSearcher searcher, Query query, Collector collector, int[] collectedPerLeaf) throws IOException {
        searcher.search(query, new CollectorManager<Collector, Void>() {
            @Override
            public Collector newCollector() {
                return countingCollector(collector, collectedPerLeaf);
            }

            @Override
            public Void reduce(Collection<Collector> collectors) {
                return null;
            }
        });
    }

    /** Counts the documents that each leaf collects, and keeps the competitive iterator of the collector. */
    private static Collector countingCollector(Collector in, int[] collectedPerLeaf) {
        return new FilterCollector(in) {
            @Override
            public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
                LeafCollector leaf = super.getLeafCollector(context);
                return new FilterLeafCollector(leaf) {
                    @Override
                    public void collect(int doc) throws IOException {
                        collectedPerLeaf[context.ord]++;
                        super.collect(doc);
                    }

                    @Override
                    public DocIdSetIterator competitiveIterator() throws IOException {
                        return leaf.competitiveIterator();
                    }
                };
            }
        };
    }

    private static final int NO_COMPETITIVE_ITERATOR = -1;

    /** How the {@code @timestamp} field is indexed, which decides whether the segment can tell cheaply that it is dense. */
    private enum Indexing {
        SKIPPER,
        POINTS,
        NONE
    }

    /**
     * Returns the first doc of the competitive iterator for a single-hit match-tail sort on a segment sorted by
     * {@code @timestamp} descending with missing values first.
     */
    private int firstCompetitiveDocOfMatchTail(int numDocsWithTimestamp, int numDocsWithoutTimestamp, Indexing indexing)
        throws IOException {
        try (Directory dir = newDirectory()) {
            SortField timestampSort = new SortField("@timestamp", SortField.Type.LONG, true, Long.MAX_VALUE);
            IndexWriterConfig iwc = new IndexWriterConfig(new MockAnalyzer(random())).setIndexSort(new Sort(timestampSort));
            try (RandomIndexWriter indexWriter = new RandomIndexWriter(random(), dir, iwc)) {
                for (int i = 0; i < numDocsWithTimestamp; i++) {
                    Document doc = new Document();
                    switch (indexing) {
                        case POINTS -> {
                            doc.add(new NumericDocValuesField("@timestamp", 1_000_000 + i));
                            doc.add(new LongPoint("@timestamp", 1_000_000 + i));
                        }
                        case SKIPPER -> doc.add(NumericDocValuesField.indexedField("@timestamp", 1_000_000 + i));
                        case NONE -> doc.add(new NumericDocValuesField("@timestamp", 1_000_000 + i));
                    }
                    indexWriter.addDocument(doc);
                }
                for (int i = 0; i < numDocsWithoutTimestamp; i++) {
                    Document doc = new Document();
                    doc.add(new NumericDocValuesField("other", i));
                    indexWriter.addDocument(doc);
                }
                indexWriter.forceMerge(1);
                try (IndexReader reader = indexWriter.getReader()) {
                    SortedNumericIndexFieldData fd = new SortedNumericIndexFieldData(
                        "@timestamp",
                        IndexNumericFieldData.NumericType.LONG,
                        CoreValuesSourceType.NUMERIC,
                        null,
                        switch (indexing) {
                            case POINTS -> IndexType.points(true, true);
                            case SKIPPER -> IndexType.skippers();
                            case NONE -> IndexType.NONE;
                        }
                    );
                    LongValuesComparatorSource source = new LongValuesComparatorSource(
                        fd,
                        null,
                        MultiValueMode.MIN,
                        null,
                        IndexNumericFieldData.NumericType.LONG
                    );
                    source.setMatchTailQuery();
                    // Ascending: the oldest documents are at the tail of a segment sorted by descending @timestamp
                    var comparator = (XLongComparator) source.newComparator("@timestamp", 1, Pruning.GREATER_THAN_OR_EQUAL_TO, false);
                    comparator.queueFull = true;
                    comparator.hitsThresholdReached = true;
                    comparator.bottom = Long.MIN_VALUE;
                    var leafComparator = comparator.getLeafComparator(reader.leaves().getFirst());
                    leafComparator.setScorer(null);
                    // The tail is set by setScorer, but the regular iterator only narrows once the hits threshold is reached
                    leafComparator.setHitsThresholdReached();
                    var iterator = leafComparator.competitiveIterator();
                    return iterator == null ? NO_COMPETITIVE_ITERATOR : iterator.nextDoc();
                }
            }
        }
    }
}
