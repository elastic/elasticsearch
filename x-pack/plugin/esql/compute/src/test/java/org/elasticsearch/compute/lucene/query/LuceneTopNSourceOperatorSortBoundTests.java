/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.FilterDocIdSetIterator;
import org.apache.lucene.search.FilterWeight;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSelector;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.unit.ByteSizeValue;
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
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.Warnings;
import org.elasticsearch.index.mapper.blockloader.docvalues.LongsBlockLoader;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortOrder;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests how the drivers of a {@link LuceneTopNSourceOperator} that sorts on a date field share the bottom of their full
 * queues through a {@link SharedSortBound}, and skip the segments that can't beat it. A sort on the field alone collects with
 * {@code BatchedTopNCollector}, a sort on the field and another key with Lucene's collectors. The tests that watch the skipping
 * run both.
 */
public class LuceneTopNSourceOperatorSortBoundTests extends ComputeTestCase {
    private static final String FIELD = "t";
    /**
     * The second sort key. The bound only holds the first one.
     */
    private static final String SECOND_FIELD = "u";

    /**
     * The tracked collector keeps the same top N as Lucene's, and its bottom is the last row of that top N once the queue
     * is full. Before, it has none.
     */
    public void testBottomIsTheLastRowOfAFullQueue() throws IOException {
        boolean descending = randomBoolean();
        boolean secondKey = randomBoolean();
        int limit = between(1, 50);
        List<Segment> segments = randomSegments();
        try (Shard shard = new Shard(segments, randomBoolean())) {
            Sort sort = sort(descending, secondKey);
            ShardContext ctx = shard.context(0, sort);
            var provider = new LuceneTopNSourceOperator.PerShardCollectorProvider(limit, false, sorts(descending, secondKey));
            var collector = provider.newPerShardCollector(ctx, true, false);
            assertThat(collector.bottomValue(), nullValue());

            int docs = 0;
            for (LeafReaderContext leaf : shard.reader.leaves()) {
                LeafCollector leafCollector = collector.getLeafCollector(leaf);
                leafCollector.setScorer(new Scorable() {
                    @Override
                    public float score() {
                        return 0;
                    }
                });
                for (int doc = 0; doc < leaf.reader().maxDoc(); doc++) {
                    leafCollector.collect(doc);
                    if (++docs < limit) {
                        assertThat(collector.bottomValue(), nullValue());
                    }
                }
            }
            Object bottom = collector.bottomValue();
            ScoreDoc[] topDocs = collector.collector.topDocs().scoreDocs;
            ScoreDoc[] expected = ctx.searcher().search(Queries.ALL_DOCS_INSTANCE, limit, sort).scoreDocs;
            assertThat(docIds(topDocs), equalTo(docIds(expected)));
            assertThat(values(topDocs), equalTo(values(expected)));
            if (docs >= limit) {
                assertThat(bottom, equalTo(((FieldDoc) topDocs[limit - 1]).fields[0]));
            } else {
                assertThat(bottom, nullValue());
            }
        }
    }

    /**
     * A collector whose sort ends each segment early, because it is a prefix of the index sort, or whose first key isn't
     * a field, isn't tracked.
     */
    public void testTracksOnlyFieldSortsThatDoNotEndSegmentsEarly() {
        Sort fieldSort = sort(randomBoolean(), randomBoolean());
        assertThat(BottomTracker.canTrack(fieldSort, null), equalTo(true));
        assertThat(BottomTracker.canTrack(fieldSort, new Sort(new SortedNumericSortField("other", SortField.Type.LONG))), equalTo(true));
        assertThat(BottomTracker.canTrack(fieldSort, fieldSort), equalTo(false));
        assertThat(BottomTracker.canTrack(Sort.RELEVANCE, null), equalTo(false));
        assertThat(BottomTracker.canTrack(Sort.INDEXORDER, null), equalTo(false));
    }

    /**
     * On a shard sorted like the top N, Lucene ends each segment once the queue is full. The collector keeps the sort Lucene
     * compares with the index sort, so it doesn't remember its bottom.
     */
    public void testIndexSortedShardIsNotTracked() throws IOException {
        boolean descending = randomBoolean();
        int limit = between(1, 50);
        Sort sort = sort(descending, false);
        try (Shard shard = new Shard(List.of(new Segment(0, 999, between(limit, 500))), false, sort, 0)) {
            ShardContext ctx = shard.context(0, sort);
            var provider = new LuceneTopNSourceOperator.PerShardCollectorProvider(limit, false, sorts(descending, false));
            var collector = provider.newPerShardCollector(ctx, true, false);
            LeafCollector leafCollector = collector.getLeafCollector(shard.reader.leaves().getFirst());
            leafCollector.setScorer(new Scorable() {
                @Override
                public float score() {
                    return 0;
                }
            });
            for (int doc = 0; doc < limit; doc++) {
                leafCollector.collect(doc);
            }
            assertThat(collector.bottomValue(), nullValue());
        }
    }

    public void testSegmentsThatCannotBeatTheBoundAreSkipped() throws IOException {
        testSegmentsThatCannotBeatTheBoundAreSkipped(true);
    }

    public void testSegmentsThatCannotBeatTheBoundAreSkippedSingleKey() throws IOException {
        testSegmentsThatCannotBeatTheBoundAreSkipped(false);
    }

    /**
     * A driver that starts after another one has offered a bound collects nothing from the segments whose values can't beat
     * it, even before its own queue is full. It may skip more once its own full queue raises the bound, but never the
     * segment with the best values, and it still emits the top N.
     */
    private void testSegmentsThatCannotBeatTheBoundAreSkipped(boolean secondKey) throws IOException {
        boolean descending = randomBoolean();
        int limit = between(1, 20);
        // Disjoint ranges, so the bound falls between segments
        List<Segment> segments = new ArrayList<>();
        int numSegments = between(3, 6);
        for (int s = 0; s < numSegments; s++) {
            segments.add(new Segment(s * 1000L, s * 1000L + 999, between(limit, 500)));
        }
        int boundSegment = between(1, numSegments - 2);
        long bound = descending ? segments.get(boundSegment).min : segments.get(boundSegment).max;
        try (Shard shard = new Shard(segments, randomBoolean())) {
            SharedSortBound sortBound = new SharedSortBound(secondKey ? 2 : 1);
            sortBound.offer(FIELD, descending == false, DateFieldMapper.Resolution.MILLISECONDS, bound);
            Map<Long, AtomicInteger> scoredByMin = new ConcurrentHashMap<>();
            Query query = new ProbingQuery(Queries.ALL_DOCS_INSTANCE, (leaf, scored) -> {
                long min = LongPoint.decodeDimension(minPacked(leaf.reader()), 0);
                scoredByMin.put(min, scored);
            });
            var factory = factory(
                List.of(shard.context(0, sort(descending, secondKey))),
                query,
                DataPartitioning.SHARD,
                1,
                limit,
                sorts(descending, secondKey),
                sortBound
            );
            List<Long> emitted = emittedValues(runDrivers(factory, 1), List.of(shard.reader));

            for (Segment segment : segments) {
                boolean beatsBound = descending ? segment.max >= bound : segment.min <= bound;
                if (beatsBound == false) {
                    assertThat("segment " + segment + " can't beat " + bound, scoredByMin.get(segment.min).get(), equalTo(0));
                }
            }
            Segment best = descending ? segments.getLast() : segments.getFirst();
            assertThat("segment " + best + " has the best values", scoredByMin.get(best.min).get(), greaterThan(0));
            for (long value : emitted) {
                assertTrue("emitted " + value + " beyond " + bound, descending ? value >= bound : value <= bound);
            }
            List<Long> expected = values(
                new IndexSearcher(shard.reader).search(Queries.ALL_DOCS_INSTANCE, limit, sort(descending, secondKey)).scoreDocs
            );
            emitted.sort(descending ? Comparator.reverseOrder() : Comparator.naturalOrder());
            assertThat(emitted, equalTo(expected));
        }
    }

    public void testSkipBlocks() throws IOException {
        testSkipBlocks(true);
    }

    public void testSkipBlocksSingleKey() throws IOException {
        testSkipBlocks(false);
    }

    private void testSkipBlocks(boolean secondKey) throws IOException {
        boolean descending = randomBoolean();
        int limit = between(1, 20);
        int interval = between(2, 64);
        int count = between(limit + 3 * interval, limit + 40 * interval);
        // The values go from the worst to the best
        Segment segment = descending ? new Segment(0, count - 1, count) : new Segment(count - 1, 0, count);
        // After the first block, and with limit documents that are at least as good. The last document of a block has its
        // best value, so that block ties with the bound and must stay.
        int boundDoc = randomBoolean() ? between(interval, count - limit) : between(2, (count - limit + 1) / interval) * interval - 1;
        long bound = descending ? boundDoc : count - 1 - boundDoc;
        try (Shard shard = new Shard(List.of(segment), false, null, interval)) {
            SharedSortBound sortBound = new SharedSortBound(secondKey ? 2 : 1);
            sortBound.offer(FIELD, descending == false, DateFieldMapper.Resolution.MILLISECONDS, bound);
            List<AtomicInteger> scored = new CopyOnWriteArrayList<>();
            Query query = new ProbingQuery(Queries.ALL_DOCS_INSTANCE, (leaf, s) -> scored.add(s));
            var factory = factory(
                List.of(shard.context(0, sort(descending, secondKey))),
                query,
                DataPartitioning.SHARD,
                1,
                limit,
                sorts(descending, secondKey),
                sortBound
            );
            List<Long> emitted = emittedValues(runDrivers(factory, 1), List.of(shard.reader));

            int canBeatBound = 0;
            DocValuesSkipper skipper = shard.reader.leaves().getFirst().reader().getDocValuesSkipper(FIELD);
            for (skipper.advance(0); skipper.minDocID(0) != DocIdSetIterator.NO_MORE_DOCS; skipper.advance(skipper.maxDocID(0) + 1)) {
                if (descending ? skipper.maxValue(0) >= bound : skipper.minValue(0) <= bound) {
                    canBeatBound += skipper.docCount(0);
                }
            }
            assertThat(canBeatBound, lessThanOrEqualTo(count - interval));
            // A driver that moves to another thread builds the scorer again, on a document the last one already reached
            int reached = scored.stream().mapToInt(AtomicInteger::get).sum();
            assertThat(reached, greaterThanOrEqualTo(canBeatBound));
            assertThat(reached, lessThan(canBeatBound + scored.size()));
            List<Long> expected = values(
                new IndexSearcher(shard.reader).search(Queries.ALL_DOCS_INSTANCE, limit, sort(descending, secondKey)).scoreDocs
            );
            emitted.sort(descending ? Comparator.reverseOrder() : Comparator.naturalOrder());
            assertThat(emitted, equalTo(expected));
        }
    }

    /**
     * Segments whose values all tie with a full queue of an earlier segment can't beat it, because the earlier documents win the
     * ties, so a driver collects nothing from them. A driver that shares the bound with others keeps the ties with it.
     */
    public void testSegmentsThatTieWithTheFullQueueAreSkipped() throws IOException {
        boolean descending = randomBoolean();
        int limit = between(1, 20);
        long value = randomLongBetween(0, 1000);
        List<Segment> segments = new ArrayList<>();
        for (int s = between(2, 5); s > 0; s--) {
            segments.add(new Segment(value, value, between(limit, 300)));
        }
        try (Shard shard = new Shard(segments, false, null, randomBoolean() ? between(2, 64) : 0)) {
            Map<Integer, AtomicInteger> scoredByDocBase = new ConcurrentHashMap<>();
            Query query = new ProbingQuery(Queries.ALL_DOCS_INSTANCE, (leaf, scored) -> scoredByDocBase.put(leaf.docBase, scored));
            var factory = factory(
                List.of(shard.context(0, sort(descending, false))),
                query,
                DataPartitioning.SHARD,
                1,
                limit,
                sorts(descending, false),
                randomBoolean() ? new SharedSortBound(1) : null
            );
            List<Long> emitted = emittedValues(runDrivers(factory, 1), List.of(shard.reader));

            assertThat(emitted, equalTo(Collections.nCopies(limit, value)));
            int first = shard.reader.leaves().getFirst().docBase;
            assertThat(scoredByDocBase.get(first).get(), greaterThan(0));
            for (LeafReaderContext leaf : shard.reader.leaves().subList(1, segments.size())) {
                assertThat("segment at " + leaf.docBase, scoredByDocBase.get(leaf.docBase).get(), equalTo(0));
            }
        }
    }

    /**
     * Once the queue is full of one value, the rest of the segment ties with it and comes after its documents, so the scorer doesn't
     * reach it.
     */
    public void testRestOfSegmentThatTiesWithTheFullQueueIsSkipped() throws IOException {
        boolean descending = randomBoolean();
        int limit = between(1, 20);
        int count = between(4 * 4096, 8 * 4096);
        long value = randomLongBetween(0, 1000);
        try (Shard shard = new Shard(List.of(new Segment(value, value, count)), false, null, between(2, 64))) {
            List<AtomicInteger> scored = new CopyOnWriteArrayList<>();
            Query query = new ProbingQuery(Queries.ALL_DOCS_INSTANCE, (leaf, s) -> scored.add(s));
            var factory = factory(
                List.of(shard.context(0, sort(descending, false))),
                query,
                DataPartitioning.SHARD,
                1,
                limit,
                sorts(descending, false),
                randomBoolean() ? new SharedSortBound(1) : null
            );
            List<Long> emitted = emittedValues(runDrivers(factory, 1), List.of(shard.reader));

            assertThat(emitted, equalTo(Collections.nCopies(limit, value)));
            // The first range fills the queue. Nothing after it is reached.
            assertThat(scored.stream().mapToInt(AtomicInteger::get).sum(), lessThanOrEqualTo(2 * 4096));
        }
    }

    public void testSkipSegmentWithoutValuesWhenMissingValuesSortLast() throws IOException {
        testSkipSegmentWithoutValuesWhenMissingValuesSortLast(true);
    }

    public void testSkipSegmentWithoutValuesWhenMissingValuesSortLastSingleKey() throws IOException {
        testSkipSegmentWithoutValuesWhenMissingValuesSortLast(false);
    }

    private void testSkipSegmentWithoutValuesWhenMissingValuesSortLast(boolean secondKey) throws IOException {
        IndexWriterConfig config = new IndexWriterConfig(new MockAnalyzer(random())).setCodec(TestUtil.getDefaultCodec())
            .setMergePolicy(NoMergePolicy.INSTANCE);
        try (Directory directory = newDirectory(); IndexWriter writer = new IndexWriter(directory, config)) {
            writer.addDocument(List.of());
            writer.flush();
            writer.addDocument(List.of(SortedNumericDocValuesField.indexedField(FIELD, 10)));
            try (IndexReader reader = DirectoryReader.open(writer)) {
                SharedSortBound sortBound = new SharedSortBound(secondKey ? 2 : 1);
                sortBound.offer(FIELD, false, DateFieldMapper.Resolution.MILLISECONDS, 10);
                List<AtomicInteger> missingSegmentScorers = new CopyOnWriteArrayList<>();
                Query query = new ProbingQuery(Queries.ALL_DOCS_INSTANCE, (leaf, scored) -> {
                    if (leaf.ord == 0) {
                        missingSegmentScorers.add(scored);
                    }
                });
                var factory = factory(
                    List.of(shardContext(reader, 0, sort(true, secondKey), true)),
                    query,
                    DataPartitioning.SHARD,
                    1,
                    1,
                    sorts(true, secondKey),
                    sortBound
                );
                assertThat(emittedValues(runDrivers(factory, 1), List.of(reader)), equalTo(List.of(10L)));
                assertThat(missingSegmentScorers.stream().mapToInt(AtomicInteger::get).sum(), equalTo(0));
            }
        }
    }

    public void testNotSkipBlockWhenMissingValuesSortFirst() throws IOException {
        testNotSkipBlockWhenMissingValuesSortFirst(true);
    }

    public void testNotSkipBlockWhenMissingValuesSortFirstSingleKey() throws IOException {
        testNotSkipBlockWhenMissingValuesSortFirst(false);
    }

    private void testNotSkipBlockWhenMissingValuesSortFirst(boolean secondKey) throws IOException {
        boolean descending = randomBoolean();
        int interval = between(2, 64);
        int count = between(4 * interval, 40 * interval);
        int missingDoc = between(0, interval - 1);
        long bound = descending ? count - 1 : 0;
        IndexWriterConfig config = new IndexWriterConfig(new MockAnalyzer(random())).setCodec(
            TestUtil.alwaysDocValuesFormat(new Lucene90DocValuesFormat(interval))
        );
        try (Directory directory = newDirectory(); IndexWriter writer = new IndexWriter(directory, config)) {
            for (int d = 0; d < count; d++) {
                long value = descending ? d : count - 1 - d;
                writer.addDocument(d == missingDoc ? List.of() : List.of(SortedNumericDocValuesField.indexedField(FIELD, value)));
            }
            try (IndexReader reader = DirectoryReader.open(writer)) {
                SortField first = new SortedNumericSortField(
                    FIELD,
                    SortField.Type.LONG,
                    descending,
                    SortedNumericSelector.Type.MIN,
                    descending ? Long.MAX_VALUE : Long.MIN_VALUE
                );
                FieldSortBuilder firstBuilder = new FieldSortBuilder(FIELD).order(descending ? SortOrder.DESC : SortOrder.ASC)
                    .missing("_first");
                Sort sort = secondKey ? new Sort(first, new SortedNumericSortField(SECOND_FIELD, SortField.Type.LONG)) : new Sort(first);
                List<SortBuilder<?>> sorts = secondKey ? List.of(firstBuilder, new FieldSortBuilder(SECOND_FIELD)) : List.of(firstBuilder);
                SharedSortBound sortBound = new SharedSortBound(secondKey ? 2 : 1);
                sortBound.offer(FIELD, descending == false, DateFieldMapper.Resolution.MILLISECONDS, bound);
                var factory = factory(
                    List.of(shardContext(reader, 0, sort, true)),
                    Queries.ALL_DOCS_INSTANCE,
                    DataPartitioning.SHARD,
                    1,
                    between(1, 20),
                    sorts,
                    sortBound
                );
                List<Integer> emitted = new ArrayList<>();
                for (Page page : runDrivers(factory, 1)) {
                    DocVector docs = page.<DocBlock>getBlock(0).asVector();
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        emitted.add(docs.docs().getInt(p));
                    }
                    page.releaseBlocks();
                }
                assertThat(emitted, hasItem(missingDoc));
            }
        }
    }

    public void testBottomIsOfferedWhileCollecting() throws IOException {
        testBottomIsOfferedWhileCollecting(true);
    }

    public void testBottomIsOfferedWhileCollectingSingleKey() throws IOException {
        testBottomIsOfferedWhileCollecting(false);
    }

    /**
     * A driver offers the bottom of its queue as soon as it is full, not only once it emits its top N. Here the segment it
     * reads first fills its queue, so the bound already skips the second segment when the driver gets its scorer.
     */
    private void testBottomIsOfferedWhileCollecting(boolean secondKey) throws IOException {
        int limit = between(1, 100);
        // Newest first, the order of a data stream
        List<Segment> segments = List.of(new Segment(1000, 1999, between(limit, 2000)), new Segment(0, 999, between(1, 2000)));
        try (Shard shard = new Shard(segments, true)) {
            SharedSortBound sortBound = new SharedSortBound(secondKey ? 2 : 1);
            List<Boolean> skippableWhenScored = new CopyOnWriteArrayList<>();
            Query query = new ProbingQuery(Queries.ALL_DOCS_INSTANCE, (leaf, scored) -> {
                if (leaf.ord == 1) {
                    long min = LongPoint.decodeDimension(minPacked(leaf.reader()), 0);
                    long max = LongPoint.decodeDimension(maxPacked(leaf.reader()), 0);
                    skippableWhenScored.add(sortBound.canSkip(FIELD, false, DateFieldMapper.Resolution.MILLISECONDS, min, max));
                }
            });
            var factory = factory(
                List.of(shard.context(0, sort(true, secondKey))),
                query,
                DataPartitioning.SHARD,
                1,
                limit,
                sorts(true, secondKey),
                sortBound
            );
            runDrivers(factory, 1);
            // A driver that moves to another thread builds the scorer again
            assertThat(skippableWhenScored, not(empty()));
            assertThat(skippableWhenScored, everyItem(equalTo(true)));
        }
    }

    /**
     * Runs a top N on a date field over several shards and segments with several drivers that share the bound. The best
     * {@code limit} rows they emit must be the best {@code limit} values of all shards. Segments hold disjoint or
     * overlapping ranges, and some shards sort their segments newest first, like a data stream. A second sort key only
     * picks which rows that tie on the first key make it, so the values of the first key still match.
     */
    public void testDriversSharingABoundEmitTopN() throws IOException {
        boolean descending = randomBoolean();
        Sort sort = sort(descending, true);
        List<SortBuilder<?>> sorts = sorts(descending, true);
        int limit = between(1, 100);
        int numShards = between(1, 3);
        List<Shard> shards = new ArrayList<>();
        try {
            List<ShardContext> contexts = new ArrayList<>();
            for (int s = 0; s < numShards; s++) {
                Shard shard = new Shard(randomSegments(), randomBoolean(), null, randomBoolean() ? 0 : between(2, 64));
                shards.add(shard);
                contexts.add(shard.context(s, sort));
            }
            Query query = randomBoolean() ? Queries.ALL_DOCS_INSTANCE : new TermQuery(new Term("k", "a"));
            int taskConcurrency = between(1, 6);
            var factory = factory(
                contexts,
                query,
                randomFrom(DataPartitioning.SHARD, DataPartitioning.SEGMENT, DataPartitioning.DOC),
                taskConcurrency,
                limit,
                sorts,
                new SharedSortBound(sorts.size())
            );

            List<Long> expected = new ArrayList<>();
            for (int s = 0; s < numShards; s++) {
                expected.addAll(values(contexts.get(s).searcher().search(query, limit, sort).scoreDocs));
            }
            List<Long> actual = emittedValues(runDrivers(factory, taskConcurrency), shards.stream().map(s -> s.reader).toList());
            Comparator<Long> order = descending ? Comparator.reverseOrder() : Comparator.naturalOrder();
            expected.sort(order);
            actual.sort(order);
            expected = expected.subList(0, Math.min(limit, expected.size()));
            assertThat(actual.size(), greaterThanOrEqualTo(expected.size()));
            assertThat(actual.subList(0, expected.size()), equalTo(expected));
        } finally {
            IOUtils.close(shards);
        }
    }

    /**
     * The values of the documents in a segment: {@code count} values spread over {@code [min, max]}, in a random order.
     */
    private record Segment(long min, long max, int count) {}

    private static List<Segment> randomSegments() {
        List<Segment> segments = new ArrayList<>();
        long start = 0;
        for (int s = between(1, 6); s > 0; s--) {
            long min = randomBoolean() ? start : Math.max(0, start - between(0, 500));
            long max = min + between(0, 1000);
            segments.add(new Segment(min, max, between(1, 1500)));
            start = max + 1;
        }
        Collections.shuffle(segments, random());
        return segments;
    }

    /**
     * A shard with one segment per {@link Segment}, in the order given or newest first, and sorted by {@code indexSort}.
     * The field has points, or a doc values skipper with blocks of {@code skipInterval} documents if that isn't 0.
     */
    private static class Shard implements Closeable {
        private final Directory directory = newDirectory();
        private final IndexReader reader;
        private final boolean skipper;

        Shard(List<Segment> segments, boolean newestFirst) throws IOException {
            this(segments, newestFirst, null, 0);
        }

        Shard(List<Segment> segments, boolean newestFirst, @Nullable Sort indexSort, int skipInterval) throws IOException {
            skipper = skipInterval != 0;
            IndexWriterConfig config = new IndexWriterConfig(new MockAnalyzer(random())).setCodec(
                skipper ? TestUtil.alwaysDocValuesFormat(new Lucene90DocValuesFormat(skipInterval)) : TestUtil.getDefaultCodec()
            ).setMergePolicy(NoMergePolicy.INSTANCE);
            if (indexSort != null) {
                config.setIndexSort(indexSort);
            }
            if (newestFirst) {
                config.setLeafSorter(Comparator.comparingLong((LeafReader r) -> {
                    try {
                        byte[] max = maxPacked(r);
                        return max == null ? Long.MIN_VALUE : LongPoint.decodeDimension(max, 0);
                    } catch (IOException e) {
                        throw new AssertionError(e);
                    }
                }).reversed());
            }
            try (IndexWriter writer = new IndexWriter(directory, config)) {
                for (Segment segment : segments) {
                    for (int d = 0; d < segment.count; d++) {
                        long value = segment.count == 1 ? segment.min : segment.min + (segment.max - segment.min) * d / (segment.count - 1);
                        List<IndexableField> doc = new ArrayList<>();
                        if (skipper) {
                            doc.add(SortedNumericDocValuesField.indexedField(FIELD, value));
                        } else {
                            doc.add(new LongPoint(FIELD, value));
                            doc.add(new SortedNumericDocValuesField(FIELD, value));
                        }
                        doc.add(new SortedNumericDocValuesField(SECOND_FIELD, randomLong()));
                        doc.add(new StringField("k", randomFrom("a", "b"), Field.Store.NO));
                        writer.addDocument(doc);
                    }
                    writer.flush();
                }
                reader = DirectoryReader.open(writer);
            }
            assertThat(reader.leaves().size(), equalTo(segments.size()));
        }

        /**
         * The context of the shard, which sorts by {@code sort}, whatever sort it is asked for.
         */
        ShardContext context(int index, Sort sort) {
            return shardContext(reader, index, sort, skipper);
        }

        @Override
        public void close() throws IOException {
            IOUtils.close(reader, directory);
        }
    }

    private static ShardContext shardContext(IndexReader reader, int index, Sort sort, boolean skipper) {
        MappedFieldType fieldType = skipper
            ? new DateFieldMapper.DateFieldType(
                FIELD,
                IndexType.skippers(),
                false,
                DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER,
                DateFieldMapper.Resolution.MILLISECONDS,
                null,
                null,
                Map.of()
            )
            : new DateFieldMapper.DateFieldType(FIELD);
        return new LuceneSourceOperatorTests.MockShardContext(reader, index) {
            @Override
            public Optional<SortAndFormats> buildSort(List<SortBuilder<?>> sorts) {
                DocValueFormat[] formats = new DocValueFormat[sort.getSort().length];
                Arrays.fill(formats, DocValueFormat.RAW);
                return Optional.of(new SortAndFormats(sort, formats));
            }

            @Override
            public MappedFieldType fieldType(String name) {
                return FIELD.equals(name) ? fieldType : null;
            }

            @Override
            public BlockLoader blockLoader(
                String name,
                boolean asUnsupportedSource,
                MappedFieldType.FieldExtractPreference fieldExtractPreference,
                BlockLoaderFunctionConfig blockLoaderFunctionConfig,
                Warnings warnings,
                ByteSizeValue blockLoaderSizeOrdinals,
                ByteSizeValue blockLoaderSizeScript
            ) {
                return new LongsBlockLoader(name);
            }
        };
    }

    private static Sort sort(boolean descending, boolean secondKey) {
        // Missing values sort last, as Elasticsearch sets them
        SortField first = new SortedNumericSortField(
            FIELD,
            SortField.Type.LONG,
            descending,
            SortedNumericSelector.Type.MIN,
            descending ? Long.MIN_VALUE : Long.MAX_VALUE
        );
        if (secondKey == false) {
            return new Sort(first);
        }
        SortField second = new SortedNumericSortField(
            SECOND_FIELD,
            SortField.Type.LONG,
            false,
            SortedNumericSelector.Type.MIN,
            Long.MAX_VALUE
        );
        return new Sort(first, second);
    }

    private static List<SortBuilder<?>> sorts(boolean descending, boolean secondKey) {
        FieldSortBuilder first = new FieldSortBuilder(FIELD).order(descending ? SortOrder.DESC : SortOrder.ASC);
        return secondKey ? List.of(first, new FieldSortBuilder(SECOND_FIELD)) : List.of(first);
    }

    private LuceneTopNSourceOperator.Factory factory(
        List<ShardContext> contexts,
        Query query,
        DataPartitioning partitioning,
        int taskConcurrency,
        int limit,
        List<SortBuilder<?>> sorts,
        SharedSortBound sortBound
    ) {
        return new LuceneTopNSourceOperator.Factory(
            contexts.size() == 1 ? new IndexedByShardIdFromSingleton<>(contexts.getFirst()) : new IndexedByShardIdFromList<>(contexts),
            c -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            partitioning,
            DataPartitioning.AutoStrategy.DEFAULT,
            taskConcurrency,
            between(10, 100),
            limit,
            sorts,
            randomLongBetween(10, 20),
            false,
            () -> 0L,
            QueryWarnings.EMIT,
            sortBound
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

    private static List<Long> emittedValues(List<Page> pages, List<IndexReader> readers) throws IOException {
        List<Long> values = new ArrayList<>();
        for (Page page : pages) {
            DocVector docs = page.<DocBlock>getBlock(0).asVector();
            for (int p = 0; p < page.getPositionCount(); p++) {
                IndexReader reader = readers.get(docs.shards().getInt(p));
                LeafReaderContext leaf = reader.leaves().get(docs.segments().getInt(p));
                SortedNumericDocValues dv = leaf.reader().getSortedNumericDocValues(FIELD);
                assertTrue(dv.advanceExact(docs.docs().getInt(p)));
                values.add(dv.nextValue());
            }
            page.releaseBlocks();
        }
        return values;
    }

    private static List<Long> values(ScoreDoc[] scoreDocs) {
        return Arrays.stream(scoreDocs).map(d -> (Long) ((FieldDoc) d).fields[0]).toList();
    }

    private static List<Integer> docIds(ScoreDoc[] scoreDocs) {
        return Arrays.stream(scoreDocs).map(d -> d.doc).toList();
    }

    private static byte[] minPacked(LeafReader reader) throws IOException {
        PointValues points = reader.getPointValues(FIELD);
        return points == null ? null : points.getMinPackedValue();
    }

    private static byte[] maxPacked(LeafReader reader) throws IOException {
        PointValues points = reader.getPointValues(FIELD);
        return points == null ? null : points.getMaxPackedValue();
    }

    /**
     * Wraps a query to see its scorers: {@code onScorer} gets the segment of each scorer the operator builds, and a counter
     * of the documents that scorer then reaches.
     */
    private static class ProbingQuery extends Query {
        private final Query in;
        private final CheckedBiConsumer<LeafReaderContext, AtomicInteger, IOException> onScorer;

        ProbingQuery(Query in, CheckedBiConsumer<LeafReaderContext, AtomicInteger, IOException> onScorer) {
            this.in = in;
            this.onScorer = onScorer;
        }

        @Override
        public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
            return new FilterWeight(this, in.createWeight(searcher, scoreMode, boost)) {
                @Override
                public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
                    ScorerSupplier supplier = in.scorerSupplier(context);
                    if (supplier == null) {
                        return null;
                    }
                    AtomicInteger scored = new AtomicInteger();
                    onScorer.accept(context, scored);
                    return new ScorerSupplier() {
                        @Override
                        public Scorer get(long leadCost) throws IOException {
                            Scorer scorer = supplier.get(leadCost);
                            DocIdSetIterator counting = new FilterDocIdSetIterator(scorer.iterator()) {
                                @Override
                                public int nextDoc() throws IOException {
                                    return count(super.nextDoc());
                                }

                                @Override
                                public int advance(int target) throws IOException {
                                    return count(super.advance(target));
                                }

                                private int count(int doc) {
                                    if (doc != NO_MORE_DOCS) {
                                        scored.incrementAndGet();
                                    }
                                    return doc;
                                }
                            };
                            return new Scorer() {
                                @Override
                                public int docID() {
                                    return counting.docID();
                                }

                                @Override
                                public DocIdSetIterator iterator() {
                                    return counting;
                                }

                                @Override
                                public float getMaxScore(int upTo) throws IOException {
                                    return scorer.getMaxScore(upTo);
                                }

                                @Override
                                public float score() throws IOException {
                                    return scorer.score();
                                }
                            };
                        }

                        @Override
                        public long cost() {
                            return supplier.cost();
                        }
                    };
                }

                @Override
                public boolean isCacheable(LeafReaderContext ctx) {
                    return false;
                }
            };
        }

        @Override
        public Query rewrite(IndexSearcher searcher) throws IOException {
            Query rewritten = in.rewrite(searcher);
            return rewritten == in ? this : new ProbingQuery(rewritten, onScorer);
        }

        @Override
        public void visit(QueryVisitor visitor) {
            in.visit(visitor);
        }

        @Override
        public String toString(String field) {
            return "probing(" + in.toString(field) + ")";
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof ProbingQuery other && in.equals(other.in) && onScorer == other.onScorer;
        }

        @Override
        public int hashCode() {
            return Objects.hash(in, System.identityHashCode(onScorer));
        }
    }
}
