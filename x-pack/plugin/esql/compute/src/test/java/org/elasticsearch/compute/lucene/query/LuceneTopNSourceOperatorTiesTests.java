/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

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
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSelector;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromList;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Tests the top N that keeps the documents that tie with its last one: the {@link TopFieldWithTiesCollector} on its own and
 * the {@link LuceneTopNSourceOperator} that sends its ties on while it collects.
 * <p>
 *     Documents have two sort keys with few distinct values, so most of them tie, and a unique id to tell them apart. What
 *     is collected is compared with a ranking of the matching documents done here: with a limit of N, the documents to
 *     return are the ones that sort before or with the N<sup>th</sup> one.
 * </p>
 */
public class LuceneTopNSourceOperatorTiesTests extends ComputeTestCase {
    private static final String ID = "id";
    private static final String NUMBER = "n";
    private static final String WORD = "w";
    private static final String TAG = "tag";

    /**
     * The values of a document. Only the documents with {@code tagged} match the {@link #taggedQuery()}.
     */
    private record Doc(int id, long number, String word, boolean tagged) {}

    /**
     * The sort keys of a test, with what the test ranks the documents by to check the result.
     */
    private record Keys(Sort sort, Comparator<Doc> comparator) {}

    private static final class Index implements Closeable {
        private final Directory directory = newDirectory();
        private final List<Doc> docs = new ArrayList<>();
        private final IndexReader reader;

        /**
         * @param cardinality how many distinct values each sort key has
         * @param indexSort the sort of the index, or {@code null}
         */
        Index(int size, int cardinality, Sort indexSort) throws IOException {
            IndexWriterConfig config = new IndexWriterConfig(new MockAnalyzer(random())).setMergePolicy(NoMergePolicy.INSTANCE);
            if (indexSort != null) {
                config.setIndexSort(indexSort);
            }
            try (IndexWriter writer = new IndexWriter(directory, config)) {
                for (int id = 0; id < size; id++) {
                    Doc doc = new Doc(id, between(0, cardinality - 1), "w" + between(0, cardinality - 1), randomBoolean());
                    docs.add(doc);
                    Document document = new Document();
                    document.add(new NumericDocValuesField(ID, id));
                    document.add(new SortedNumericDocValuesField(NUMBER, doc.number));
                    // With points the comparator of the first sort key skips the documents that can't beat the bottom
                    document.add(new LongPoint(NUMBER, doc.number));
                    document.add(new SortedDocValuesField(WORD, new BytesRef(doc.word)));
                    if (doc.tagged) {
                        document.add(new StringField(TAG, "yes", Field.Store.NO));
                    }
                    writer.addDocument(document);
                    if (rarely()) {
                        // Many segments, so the bottom of the queue and its ties move from one to the next
                        writer.commit();
                    }
                }
            }
            reader = DirectoryReader.open(directory);
        }

        List<Doc> matching(Query query) {
            return query instanceof TermQuery ? docs.stream().filter(Doc::tagged).toList() : docs;
        }

        /**
         * The ids of the documents that a top N with ties has to return: the first {@code limit} of the matching documents
         * and the ones that tie with the last of them.
         */
        Set<Integer> expected(Query query, Comparator<Doc> comparator, int limit) {
            List<Doc> sorted = matching(query).stream().sorted(comparator).toList();
            if (sorted.size() <= limit) {
                return ids(sorted);
            }
            Doc last = sorted.get(limit - 1);
            return ids(sorted.stream().filter(d -> comparator.compare(d, last) <= 0).toList());
        }

        int id(int shardDoc) throws IOException {
            LeafReaderContext leaf = reader.leaves().get(ReaderUtil.subIndex(shardDoc, reader.leaves()));
            return id(leaf, shardDoc - leaf.docBase);
        }

        int id(LeafReaderContext leaf, int doc) throws IOException {
            NumericDocValues ids = leaf.reader().getNumericDocValues(ID);
            assertTrue(ids.advanceExact(doc));
            return Math.toIntExact(ids.longValue());
        }

        @Override
        public void close() throws IOException {
            IOUtils.close(reader, directory);
        }
    }

    private static Set<Integer> ids(List<Doc> docs) {
        Set<Integer> ids = new HashSet<>();
        docs.forEach(d -> ids.add(d.id));
        return ids;
    }

    private static Query taggedQuery() {
        return new TermQuery(new Term(TAG, "yes"));
    }

    private static Query randomQuery() {
        return randomBoolean() ? Queries.ALL_DOCS_INSTANCE : taggedQuery();
    }

    private static Keys randomKeys() {
        boolean numberReverse = randomBoolean();
        boolean wordReverse = randomBoolean();
        SortField number = new SortedNumericSortField(NUMBER, SortField.Type.LONG, numberReverse, SortedNumericSelector.Type.MIN);
        SortField word = new SortField(WORD, SortField.Type.STRING, wordReverse);
        Comparator<Doc> byNumber = Comparator.comparingLong(Doc::number);
        Comparator<Doc> byWord = Comparator.comparing(Doc::word);
        if (numberReverse) {
            byNumber = byNumber.reversed();
        }
        if (wordReverse) {
            byWord = byWord.reversed();
        }
        return switch (between(0, 3)) {
            case 0 -> new Keys(new Sort(number), byNumber);
            case 1 -> new Keys(new Sort(word), byWord);
            case 2 -> new Keys(new Sort(number, word), byNumber.thenComparing(byWord));
            case 3 -> new Keys(new Sort(word, number), byWord.thenComparing(byNumber));
            default -> throw new AssertionError();
        };
    }

    /**
     * The collector returns exactly the top N and the documents that tie with its last one when nothing is drained.
     */
    public void testCollectorKeepsTies() throws IOException {
        Keys keys = randomKeys();
        try (Index index = new Index(between(1, 2000), between(1, 20), randomIndexSort(keys))) {
            Query query = randomQuery();
            int limit = between(1, 50);
            TopFieldWithTiesCollector collector = new TopFieldWithTiesCollector(keys.sort, limit);
            collect(index, query, collector, null);

            ScoreDoc[] topDocs = collector.topDocs().scoreDocs;
            List<Integer> collected = new ArrayList<>();
            for (ScoreDoc doc : topDocs) {
                collected.add(index.id(doc.doc));
            }
            Set<Integer> expected = index.expected(query, keys.comparator, limit);
            assertThat(new HashSet<>(collected), equalTo(expected));
            assertThat("no document is returned twice", collected.size(), equalTo(expected.size()));

            // The top N comes first and in order, the ties that didn't make it into the queue follow it
            List<Doc> top = collected.stream().limit(limit).map(index.docs::get).toList();
            for (int i = 1; i < top.size(); i++) {
                assertThat(keys.comparator.compare(top.get(i - 1), top.get(i)), lessThanOrEqualTo(0));
            }
        }
    }

    /**
     * Draining the buffer of ties while collecting, as the operator does, never loses a document of the result. It can
     * add documents that a better bottom of the queue would have cleared, which the caller's own top N drops.
     */
    public void testCollectorWithDrainedTies() throws IOException {
        Keys keys = randomKeys();
        try (Index index = new Index(between(1, 2000), between(1, 20), randomIndexSort(keys))) {
            Query query = randomQuery();
            int limit = between(1, 50);
            TopFieldWithTiesCollector collector = new TopFieldWithTiesCollector(keys.sort, limit);
            List<Integer> collected = new ArrayList<>();
            collect(index, query, collector, collected);
            for (ScoreDoc doc : collector.topDocs().scoreDocs) {
                collected.add(index.id(doc.doc));
            }

            assertThat(new HashSet<>(collected).size(), equalTo(collected.size()));
            assertThat(collected, hasItems(index.expected(query, keys.comparator, limit).toArray(Integer[]::new)));
            assertThat(collected, everyItem(in(ids(index.matching(query)))));
        }
    }

    public void testCollectorRejectsSortsWithoutTies() {
        Exception e = expectThrows(IllegalArgumentException.class, () -> new TopFieldWithTiesCollector(Sort.RELEVANCE, 10));
        assertThat(e.getMessage(), containsString("sorting by SCORE is not supported"));
        e = expectThrows(IllegalArgumentException.class, () -> new TopFieldWithTiesCollector(Sort.INDEXORDER, 10));
        assertThat(e.getMessage(), containsString("sorting by DOC is not supported"));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> new LuceneTopNSourceOperator.PerShardCollectorProvider(10, true, List.of(new FieldSortBuilder(NUMBER)), true)
        );
        assertThat(e.getMessage(), containsString("can't keep the ties of a top N that needs scores"));
    }

    /**
     * The operator emits the top N of each shard and all the documents that tie with its last one, however many pages
     * that takes and however the shard is split between the drivers.
     */
    public void testOperatorEmitsTies() throws IOException {
        Keys keys = randomKeys();
        int shards = between(1, 3);
        List<Index> indices = new ArrayList<>();
        try {
            List<ShardContext> contexts = new ArrayList<>();
            for (int s = 0; s < shards; s++) {
                Index index = new Index(between(1, 2000), between(1, 20), randomIndexSort(keys));
                indices.add(index);
                contexts.add(shardContext(index.reader, s, keys.sort));
            }
            Query query = randomQuery();
            int limit = between(1, 50);
            int drivers = between(1, 4);
            var factory = factory(contexts, query, randomFrom(DataPartitioning.values()), drivers, between(1, 100), limit);
            assertThat(factory.describe(), containsString("keepSortTies = true"));

            List<Set<Integer>> emitted = emittedIds(runDrivers(factory, drivers), indices);
            for (int s = 0; s < shards; s++) {
                Index index = indices.get(s);
                // Each driver collects its own top N of the part of the shard it reads, so together they emit at least
                // the top N of the shard with its ties
                assertThat(emitted.get(s), hasItems(index.expected(query, keys.comparator, limit).toArray(Integer[]::new)));
                assertThat(emitted.get(s), everyItem(in(ids(index.matching(query)))));
            }
        } finally {
            IOUtils.close(indices);
        }
    }

    /**
     * When every document ties the operator emits all of them, in pages while it collects: it never holds more of them
     * than a page and what one range of documents adds.
     */
    public void testOperatorEmitsAllTheDocumentsThatTie() throws IOException {
        Sort sort = new Sort(new SortedNumericSortField(NUMBER, SortField.Type.LONG, randomBoolean(), SortedNumericSelector.Type.MIN));
        int size = between(10_000, 20_000);
        try (Index index = new Index(size, 1, null)) {
            int limit = between(1, 50);
            int maxPageSize = between(10, 100);
            var factory = factory(
                List.of(shardContext(index.reader, 0, sort)),
                Queries.ALL_DOCS_INSTANCE,
                DataPartitioning.SHARD,
                1,
                maxPageSize,
                limit
            );
            List<Page> pages = runDrivers(factory, 1);
            assertThat(pages.size(), greaterThanOrEqualTo(size / maxPageSize));
            for (Page page : pages) {
                assertThat(page.getPositionCount(), lessThanOrEqualTo(maxPageSize));
            }
            List<Set<Integer>> emitted = emittedIds(pages, List.of(index));
            assertThat(emitted.getFirst(), equalTo(ids(index.docs)));
        }
    }

    /**
     * Collects like the operator: a segment at a time, in ranges of documents.
     *
     * @param drained if not {@code null}, ties are drained between the ranges and their ids added here
     */
    private static void collect(Index index, Query query, TopFieldWithTiesCollector collector, List<Integer> drained) throws IOException {
        IndexSearcher searcher = new IndexSearcher(index.reader);
        Weight weight = searcher.createWeight(searcher.rewrite(query), collector.scoreMode(), 1);
        for (LeafReaderContext leaf : index.reader.leaves()) {
            BulkScorer scorer = weight.bulkScorer(leaf);
            if (scorer == null) {
                continue;
            }
            LeafCollector leafCollector = collector.getLeafCollector(leaf);
            int maxDoc = leaf.reader().maxDoc();
            int position = 0;
            try {
                while (position < maxDoc) {
                    int end = randomBoolean() ? maxDoc : Math.min(maxDoc, position + between(1, 100));
                    position = scorer.score(leafCollector, leaf.reader().getLiveDocs(), position, end);
                    if (position == DocIdSetIterator.NO_MORE_DOCS) {
                        break;
                    }
                    position = Math.max(position, end);
                    if (drained != null && randomBoolean()) {
                        drain(index, collector, drained);
                    }
                }
            } catch (CollectionTerminatedException e) {
                // The segment is sorted like the query, and the rest of it can't make the top N
            }
        }
        if (drained != null && randomBoolean()) {
            drain(index, collector, drained);
        }
    }

    private static void drain(Index index, TopFieldWithTiesCollector collector, List<Integer> drained) throws IOException {
        if (collector.tieCount() > 0 && randomBoolean()) {
            // The way the operator drains: the ties of the segment of the last one, in the order they were collected
            List<LeafReaderContext> leaves = index.reader.leaves();
            LeafReaderContext leaf = leaves.get(ReaderUtil.subIndex(collector.lastTie(), leaves));
            int before = collector.tieCount();
            int[] ties = collector.drainTies(between(1, 100), leaf.docBase, leaf.docBase + leaf.reader().maxDoc());
            assertThat(ties.length, greaterThan(0));
            assertThat(collector.tieCount(), equalTo(before - ties.length));
            for (int doc : ties) {
                assertThat(doc, both(greaterThanOrEqualTo(leaf.docBase)).and(lessThan(leaf.docBase + leaf.reader().maxDoc())));
                drained.add(index.id(doc));
            }
            return;
        }
        for (int doc : collector.drainTies(between(1, 100))) {
            drained.add(index.id(doc));
        }
    }

    /**
     * An index sort that the sort of the query is a prefix of, so the collector ends the segments early, or another one,
     * or none.
     */
    private static Sort randomIndexSort(Keys keys) {
        return switch (between(0, 2)) {
            case 0 -> null;
            case 1 -> keys.sort;
            case 2 -> new Sort(new SortedNumericSortField(NUMBER, SortField.Type.LONG, randomBoolean(), SortedNumericSelector.Type.MIN));
            default -> throw new AssertionError();
        };
    }

    /**
     * A shard that sorts by {@code sort} whatever the sort builders are. Building a sort from the builders takes the
     * mappings of a real shard.
     */
    private static ShardContext shardContext(IndexReader reader, int index, Sort sort) {
        return new LuceneSourceOperatorTests.MockShardContext(reader, index) {
            @Override
            public Optional<SortAndFormats> buildSort(List<SortBuilder<?>> sorts) {
                DocValueFormat[] formats = new DocValueFormat[sort.getSort().length];
                Arrays.fill(formats, DocValueFormat.RAW);
                return Optional.of(new SortAndFormats(sort, formats));
            }
        };
    }

    private LuceneTopNSourceOperator.Factory factory(
        List<ShardContext> contexts,
        Query query,
        DataPartitioning partitioning,
        int taskConcurrency,
        int maxPageSize,
        int limit
    ) {
        return new LuceneTopNSourceOperator.Factory(
            contexts.size() == 1 ? new IndexedByShardIdFromSingleton<>(contexts.getFirst()) : new IndexedByShardIdFromList<>(contexts),
            c -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            partitioning,
            DataPartitioning.AutoStrategy.DEFAULT,
            taskConcurrency,
            maxPageSize,
            limit,
            List.of(new FieldSortBuilder(NUMBER)),
            randomLongBetween(10, 20),
            false,
            () -> 0L,
            QueryWarnings.EMIT,
            null,
            true
        );
    }

    private List<Page> runDrivers(LuceneTopNSourceOperator.Factory factory, int drivers) {
        List<Page> results = new CopyOnWriteArrayList<>();
        List<Driver> toRun = new ArrayList<>();
        for (int i = 0; i < drivers; i++) {
            var blockFactory = blockFactory();
            DriverContext driverContext = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
            toRun.add(
                TestDriverFactory.create(driverContext, factory.get(driverContext), List.of(), new TestResultPageSinkOperator(results::add))
            );
        }
        new TestDriverRunner().run(toRun);
        return results;
    }

    /**
     * The ids of the documents of the pages, by shard. Fails if a document was emitted twice.
     */
    private static List<Set<Integer>> emittedIds(List<Page> pages, List<Index> indices) throws IOException {
        List<Set<Integer>> ids = new ArrayList<>();
        for (int s = 0; s < indices.size(); s++) {
            ids.add(new HashSet<>());
        }
        for (Page page : pages) {
            assertThat(page.getBlockCount(), equalTo(1));
            DocVector docs = page.<DocBlock>getBlock(0).asVector();
            for (int p = 0; p < page.getPositionCount(); p++) {
                int shard = docs.shards().getInt(p);
                Index index = indices.get(shard);
                LeafReaderContext leaf = index.reader.leaves().get(docs.segments().getInt(p));
                assertTrue("emitted twice", ids.get(shard).add(index.id(leaf, docs.docs().getInt(p))));
            }
            page.releaseBlocks();
        }
        return ids;
    }
}
