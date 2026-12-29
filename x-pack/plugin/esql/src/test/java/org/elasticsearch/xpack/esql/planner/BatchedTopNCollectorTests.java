/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.Bits;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneTopNSourceOperator;
import org.elasticsearch.compute.lucene.query.SharedSortBound;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortParser;
import org.elasticsearch.index.cache.query.TrivialQueryCachingPolicy;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.ScoreSortBuilder;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.xpack.esql.index.EsqlIndexSortParser;
import org.junit.BeforeClass;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItems;

/**
 * Checks the top N of every {@link LuceneTopNSourceOperator.CollectorKind} against the top N of all matching documents, on
 * fields with missing and multiple values, ties, filters, several segments and random index sorts. With one driver the rows of
 * the batched collector are the rows of Lucene's, in the same order.
 */
public class BatchedTopNCollectorTests extends MapperServiceTestCase {
    private static final long START = 1_600_000_000_000L;

    @BeforeClass
    public static void initParser() {
        IndexSortParser.init(new EsqlIndexSortParser());
    }

    public void testTopN() throws IOException {
        String type = randomFrom("date", "date_nanos", "long");
        boolean ascending = randomBoolean();
        String missing = randomFrom("_first", "_last", null);
        Settings.Builder settings = Settings.builder();
        switch (between(0, 3)) {
            case 0 -> {
            }
            case 1 -> {
                settings.putList("index.sort.field", "v");
                settings.putList("index.sort.order", randomFrom("asc", "desc"));
                settings.putList("index.sort.missing", randomFrom("_first", "_last"));
            }
            case 3 -> settings.putList("index.sort.field", "k");
            case 2 -> {
                String key = type.equals("long") ? "v / 3" : "DATE_TRUNC(" + randomFrom("1 second", "1 minute", "1 week") + ", v)";
                settings.put("index.sort", key + " " + randomFrom("ASC", "DESC") + " NULLS " + randomFrom("FIRST", "LAST") + ", k");
            }
            default -> throw new AssertionError();
        }
        checkTopN(type, settings.build(), between(0, 3000), randomBoolean(), randomBoolean(), between(1, 100), ascending, missing);
    }

    /**
     * An index sorted on a key that never decreases as the sorted field grows, in the order of the query, with runs of equal
     * keys longer than a range of the collector and values that rarely tie, so that stopping a slice too early changes the top N.
     */
    public void testTopNOnNonDecreasingKey() throws IOException {
        String type = randomFrom("date", "date_nanos");
        boolean ascending = randomBoolean();
        String missing = randomFrom("_first", "_last");
        String key = "DATE_TRUNC(1 hour, v)";
        String nulls = "_first".equals(missing) ? "FIRST" : "LAST";
        Settings settings = Settings.builder().put("index.sort", key + (ascending ? " ASC" : " DESC") + " NULLS " + nulls + ", k").build();
        // One to three hours of seconds, in one segment
        checkTopN(type, settings, between(10_000, 30_000), true, randomBoolean(), between(1_000, 10_000), ascending, missing);
    }

    /**
     * An index sorted ascending on a truncated date that holds the smallest date, whose truncation overflows.
     */
    public void testTopNOnNonDecreasingKeyWithSmallestDate() throws IOException {
        Settings settings = Settings.builder().put("index.sort", "DATE_TRUNC(1 hour, v) ASC NULLS LAST, k").build();
        MapperService mapperService = createMapperService(settings, """
            {"_doc": {"properties": {"v": {"type": "date"}, "k": {"type": "keyword"}}}}""");
        int docCount = between(10_000, 30_000);
        withLuceneIndex(mapperService, iw -> {
            for (int i = 0; i < docCount; i++) {
                long v = i == 0 ? Long.MIN_VALUE : START + randomIntBetween(0, 10_000) * 1000L;
                iw.addDocuments(
                    mapperService.documentMapper()
                        .parse(source(Integer.toString(i), b -> b.field("k", randomFrom("a", "b")).field("v", v), null))
                        .docs()
                );
            }
            iw.forceMerge(1);
        }, reader -> {
            IndexSearcher searcher = new ContextIndexSearcher(
                reader,
                IndexSearcher.getDefaultSimilarity(),
                null,
                TrivialQueryCachingPolicy.NEVER,
                false
            );
            var ctx = createSearchExecutionContext(mapperService, searcher);
            ShardContext shardContext = new EsPhysicalOperationProviders.DefaultShardContext(0, () -> {}, ctx, AliasFilter.EMPTY);
            FieldSortBuilder sort = new FieldSortBuilder("v").order(SortOrder.ASC).missing("_last");
            int limit = between(1, 300);
            List<Long> expected = topN(reader, limit, true, false, docsOf(searcher, Queries.ALL_DOCS_INSTANCE));
            assertThat(expected.getFirst(), equalTo(Long.MIN_VALUE));
            for (var kind : LuceneTopNSourceOperator.CollectorKind.values()) {
                LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
                List<Integer> emitted = run(shardContext, Queries.ALL_DOCS_INSTANCE, List.of(sort), limit, kind, breaker);
                assertThat(breaker.getUsed(), equalTo(0L));
                assertThat(kind + " limit " + limit, topN(reader, limit, true, false, emitted), equalTo(expected));
            }
        });
    }

    /**
     * An ascending sort on an index in descending order of the sort field, with points and no skipper, where the bound tightens on
     * nearly every range of the collector and a sparse filter leaves a few documents in each.
     */
    public void testTopNWhenTheBoundTightensOnEveryRange() throws IOException {
        MapperService mapperService = createMapperService("""
            {"_doc": {"properties": {"v": {"type": "date"}, "k": {"type": "keyword"}}}}""");
        int docCount = between(20_000, 60_000);
        withLuceneIndex(mapperService, iw -> {
            for (int i = 0; i < docCount; i++) {
                long v = START + (docCount - i) * 1000L;
                iw.addDocuments(
                    mapperService.documentMapper()
                        .parse(source(Integer.toString(i), b -> b.field("k", randomFrom("a", "b", "c", "d")).field("v", v), null))
                        .docs()
                );
            }
            iw.forceMerge(1);
        }, reader -> {
            IndexSearcher searcher = new ContextIndexSearcher(
                reader,
                IndexSearcher.getDefaultSimilarity(),
                null,
                TrivialQueryCachingPolicy.NEVER,
                false
            );
            var ctx = createSearchExecutionContext(mapperService, searcher);
            ShardContext shardContext = new EsPhysicalOperationProviders.DefaultShardContext(0, () -> {}, ctx, AliasFilter.EMPTY);
            Query query = new TermQueryBuilder("k", "a").toQuery(ctx);
            FieldSortBuilder sort = new FieldSortBuilder("v").order(SortOrder.ASC).missing("_last");
            int limit = between(1, 100);
            List<Long> expected = topN(reader, limit, true, false, docsOf(searcher, query));
            for (var kind : LuceneTopNSourceOperator.CollectorKind.values()) {
                LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
                List<Integer> emitted = run(shardContext, query, List.of(sort), limit, kind, breaker);
                assertThat(breaker.getUsed(), equalTo(0L));
                assertThat(kind + " limit " + limit, topN(reader, limit, true, false, emitted), equalTo(expected));
            }
        });
    }

    private void checkTopN(
        String type,
        Settings settings,
        int docCount,
        boolean forceMerge,
        boolean multiValued,
        int distinct,
        boolean ascending,
        String missing
    ) throws IOException {
        MapperService mapperService = createMapperService(settings, """
            {"_doc": {"properties": {"v": {"type": "%s"}, "k": {"type": "keyword"}}}}""".replace("%s", type));
        withLuceneIndex(mapperService, iw -> {
            for (int i = 0; i < docCount; i++) {
                int values = multiValued ? randomFrom(0, 1, 1, 1, 1, 2, 3) : randomFrom(0, 1, 1, 1, 1);
                if (i > 0 && randomInt(400) == 0) {
                    // Another segment
                    iw.commit();
                }
                iw.addDocuments(mapperService.documentMapper().parse(source(Integer.toString(i), b -> {
                    b.field("k", randomFrom("a", "b", "c"));
                    if (values == 1) {
                        b.field("v", value(type, distinct));
                    } else if (values > 1) {
                        b.startArray("v");
                        for (int v = 0; v < values; v++) {
                            b.value(value(type, distinct));
                        }
                        b.endArray();
                    }
                }, null)).docs());
            }
            if (forceMerge) {
                iw.forceMerge(1);
            }
        }, reader -> {
            IndexSearcher searcher = new ContextIndexSearcher(
                reader,
                IndexSearcher.getDefaultSimilarity(),
                null,
                TrivialQueryCachingPolicy.NEVER,
                false
            );
            var ctx = createSearchExecutionContext(mapperService, searcher);
            ShardContext shardContext = new EsPhysicalOperationProviders.DefaultShardContext(0, () -> {}, ctx, AliasFilter.EMPTY);
            Query query = randomBoolean() ? Queries.ALL_DOCS_INSTANCE : new TermQueryBuilder("k", "a").toQuery(ctx);
            FieldSortBuilder sort = new FieldSortBuilder("v").order(ascending ? SortOrder.ASC : SortOrder.DESC).missing(missing);
            List<Integer> matching = docsOf(searcher, query);
            // Sometimes more than the matching documents
            int limit = randomBoolean() ? between(1, 300) : matching.size() + between(1, 10);
            List<Long> expected = topN(reader, limit, ascending, "_first".equals(missing), matching);
            for (var kind : LuceneTopNSourceOperator.CollectorKind.values()) {
                LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
                List<Integer> emitted = run(shardContext, query, List.of(sort), limit, kind, breaker, between(1, 4), false);
                assertThat(breaker.getUsed(), equalTo(0L));
                List<Long> actual = topN(reader, limit, ascending, "_first".equals(missing), emitted);
                assertThat(kind + " " + sort + " limit " + limit, actual, equalTo(expected));
            }
            // One driver reads the segments in order and breaks ties on the smaller document, like Lucene
            LimitedBreaker lucene = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
            LimitedBreaker batched = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
            List<Integer> luceneRows = run(
                shardContext,
                query,
                List.of(sort),
                limit,
                LuceneTopNSourceOperator.CollectorKind.LUCENE,
                lucene,
                1,
                true
            );
            List<Integer> batchedRows = run(
                shardContext,
                query,
                List.of(sort),
                limit,
                LuceneTopNSourceOperator.CollectorKind.AUTO,
                batched,
                1,
                true
            );
            assertThat(sort + " limit " + limit, batchedRows, equalTo(luceneRows));
        });
    }

    /**
     * The planner's default collects with the batched collector on a plain sort of one long or date field with doc values, and
     * with Lucene's collectors on any other.
     */
    public void testAutoPicksBatchedOnPlainSorts() throws IOException {
        Settings.Builder settings = Settings.builder();
        switch (between(0, 2)) {
            case 0 -> {
            }
            case 1 -> settings.putList("index.sort.field", "v");
            case 2 -> settings.put("index.sort", "DATE_TRUNC(1 hour, v) DESC NULLS LAST");
            default -> throw new AssertionError();
        }
        SortOrder order = randomFrom(SortOrder.values());
        String missing = randomFrom("_first", "_last", null);
        MapperService mapperService = createMapperService(settings.build(), """
            {"_doc": {"properties": {
              "v": {"type": "date"},
              "l": {"type": "long"},
              "i": {"type": "integer"},
              "k": {"type": "keyword"},
              "n": {"type": "long", "doc_values": false}
            }}}""");
        withLuceneIndex(
            mapperService,
            iw -> iw.addDocuments(
                mapperService.documentMapper()
                    .parse(source("0", b -> b.field("v", START).field("l", 1).field("i", 1).field("k", "a").field("n", 1), null))
                    .docs()
            ),
            reader -> {
                var ctx = createSearchExecutionContext(mapperService, newSearcher(reader));
                ShardContext shardContext = new EsPhysicalOperationProviders.DefaultShardContext(0, () -> {}, ctx, AliasFilter.EMPTY);
                for (String field : List.of("v", "l")) {
                    List<SortBuilder<?>> sorts = List.of(new FieldSortBuilder(field).order(order).missing(missing));
                    assertThat(field, LuceneTopNSourceOperator.CollectorKind.AUTO.batched(shardContext, sorts, false), equalTo(true));
                    assertThat(field, LuceneTopNSourceOperator.CollectorKind.AUTO.batched(shardContext, sorts, true), equalTo(false));
                    assertThat(field, LuceneTopNSourceOperator.CollectorKind.LUCENE.batched(shardContext, sorts, false), equalTo(false));
                }
                for (String field : List.of("i", "k", "n", "unmapped")) {
                    List<SortBuilder<?>> sorts = List.of(new FieldSortBuilder(field).order(order).missing(missing));
                    assertThat(field, LuceneTopNSourceOperator.CollectorKind.AUTO.batched(shardContext, sorts, false), equalTo(false));
                }
                List<SortBuilder<?>> two = List.of(new FieldSortBuilder("v").order(order), new FieldSortBuilder("l").order(order));
                assertThat(LuceneTopNSourceOperator.CollectorKind.AUTO.batched(shardContext, two, false), equalTo(false));
                List<SortBuilder<?>> score = List.of(new ScoreSortBuilder());
                assertThat(LuceneTopNSourceOperator.CollectorKind.AUTO.batched(shardContext, score, false), equalTo(false));
            }
        );
    }

    /**
     * A breaker too small for the arrays of the collector breaks while they grow, and the collector releases what it charged.
     */
    public void testBreaks() throws IOException {
        MapperService mapperService = createMapperService("""
            {"_doc": {"properties": {"v": {"type": "long"}}}}""");
        int docCount = between(5000, 20000);
        withLuceneIndex(mapperService, iw -> {
            for (int i = 0; i < docCount; i++) {
                long value = i;
                iw.addDocuments(mapperService.documentMapper().parse(source(Integer.toString(i), b -> b.field("v", value), null)).docs());
            }
        }, reader -> {
            IndexSearcher searcher = new ContextIndexSearcher(
                reader,
                IndexSearcher.getDefaultSimilarity(),
                null,
                TrivialQueryCachingPolicy.NEVER,
                false
            );
            var ctx = createSearchExecutionContext(mapperService, searcher);
            ShardContext shardContext = new EsPhysicalOperationProviders.DefaultShardContext(0, () -> {}, ctx, AliasFilter.EMPTY);
            FieldSortBuilder sort = new FieldSortBuilder("v").order(randomFrom(SortOrder.values()));
            LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofBytes(between(1024, 8 * 1024)));
            expectThrows(
                CircuitBreakingException.class,
                () -> run(
                    shardContext,
                    Queries.ALL_DOCS_INSTANCE,
                    List.of(sort),
                    between(1, 10000),
                    LuceneTopNSourceOperator.CollectorKind.AUTO,
                    breaker
                )
            );
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /**
     * A {@code long} field with binary doc values on an index sorted first on a computed key of another field.
     */
    public void testBinaryLongOnComputedKey() throws IOException {
        assumeTrue("behind a feature flag", IndexSettings.BINARY_NUMERIC_DOC_VALUES_FEATURE_FLAG.isEnabled());
        Settings settings = Settings.builder()
            .put("index.mode", "columnar")
            .put("index.binary_numeric_doc_values.enabled", true)
            .put("index.sort", "DATE_TRUNC(1 hour, t) DESC NULLS LAST")
            .build();
        MapperService mapperService = createMapperService(settings, """
            {"_doc": {"properties": {"v": {"type": "long"}, "t": {"type": "date"}}}}""");
        withLuceneIndex(mapperService, iw -> {
            for (int i = 0; i < 10; i++) {
                int n = i;
                iw.addDocuments(mapperService.documentMapper().parse(source(Integer.toString(i), b -> {
                    b.field("v", n);
                    b.field("t", START + n * 3_600_000L);
                }, null)).docs());
            }
            iw.forceMerge(1);
        }, reader -> {
            var ctx = createSearchExecutionContext(mapperService, newSearcher(reader));
            ShardContext shardContext = new EsPhysicalOperationProviders.DefaultShardContext(0, () -> {}, ctx, AliasFilter.EMPTY);
            List<SortBuilder<?>> sorts = List.of(new FieldSortBuilder("v").order(SortOrder.DESC).missing("_last"));
            LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
            List<Integer> docs = run(
                shardContext,
                Queries.ALL_DOCS_INSTANCE,
                sorts,
                3,
                LuceneTopNSourceOperator.CollectorKind.AUTO,
                breaker
            );
            assertThat(breaker.getUsed(), equalTo(0L));
            // The index sort puts the largest values first
            assertThat(docs, hasItems(0, 1, 2));
        });
    }

    private static Object value(String type, int distinct) {
        long v = randomIntBetween(0, distinct);
        return switch (type) {
            case "date" -> START + v * 1000;
            case "date_nanos" -> Instant.ofEpochMilli(START + v * 1000).plusNanos(v).toString();
            case "long" -> v - distinct / 2;
            default -> throw new IllegalArgumentException(type);
        };
    }

    private List<Integer> run(
        ShardContext shardContext,
        Query query,
        List<SortBuilder<?>> sorts,
        int limit,
        LuceneTopNSourceOperator.CollectorKind kind,
        CircuitBreaker breaker
    ) throws IOException {
        return run(shardContext, query, sorts, limit, kind, breaker, between(1, 3), false);
    }

    /**
     * @param exact whether the run is the same for every collector: the drivers don't share a bound and the shard is read by one
     *              slice, so the rows don't depend on the order the drivers run in
     */
    private List<Integer> run(
        ShardContext shardContext,
        Query query,
        List<SortBuilder<?>> sorts,
        int limit,
        LuceneTopNSourceOperator.CollectorKind kind,
        CircuitBreaker breaker,
        int drivers,
        boolean exact
    ) throws IOException {
        LuceneTopNSourceOperator.Factory factory = new LuceneTopNSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shardContext),
            c -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            exact ? DataPartitioning.SHARD : randomFrom(DataPartitioning.SHARD, DataPartitioning.SEGMENT, DataPartitioning.DOC),
            LuceneTopNSourceOperator.autoStrategy(sorts, false, LuceneSliceQueue.MIN_DOCS_PER_SLICE),
            drivers,
            between(1, 100),
            limit,
            sorts,
            Long.BYTES,
            false,
            () -> 0,
            QueryWarnings.NOOP,
            exact == false && randomBoolean() ? new SharedSortBound(sorts.size()) : null,
            kind
        );
        BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        List<SourceOperator> operators = new ArrayList<>();
        List<Integer> docs = new ArrayList<>();
        try {
            for (int d = 0; d < drivers; d++) {
                operators.add(factory.get(new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null)));
            }
            List<LeafReaderContext> leaves = shardContext.searcher().getIndexReader().leaves();
            for (SourceOperator operator : operators) {
                while (operator.isFinished() == false) {
                    Page page = operator.getOutput();
                    if (page == null) {
                        continue;
                    }
                    try {
                        DocVector vector = ((DocBlock) page.getBlock(0)).asVector();
                        for (int p = 0; p < page.getPositionCount(); p++) {
                            docs.add(leaves.get(vector.segments().getInt(p)).docBase + vector.docs().getInt(p));
                        }
                    } finally {
                        page.releaseBlocks();
                    }
                }
            }
        } finally {
            Releasables.close(operators);
        }
        return docs;
    }

    private static List<Integer> docsOf(IndexSearcher searcher, Query query) throws IOException {
        List<Integer> docs = new ArrayList<>();
        Weight weight = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1);
        for (LeafReaderContext leaf : searcher.getIndexReader().leaves()) {
            Scorer scorer = weight.scorer(leaf);
            if (scorer == null) {
                continue;
            }
            Bits liveDocs = leaf.reader().getLiveDocs();
            DocIdSetIterator it = scorer.iterator();
            for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
                if (liveDocs == null || liveDocs.get(doc)) {
                    docs.add(leaf.docBase + doc);
                }
            }
        }
        return docs;
    }

    /**
     * The keys of the best {@code limit} of {@code docs}, ordered on the smallest value ascending or the largest descending. Which
     * of the documents that tie are returned isn't defined, so only their keys are compared.
     */
    private static List<Long> topN(DirectoryReader reader, int limit, boolean ascending, boolean missingFirst, List<Integer> docs)
        throws IOException {
        List<long[]> keyed = new ArrayList<>();
        for (int doc : docs) {
            keyed.add(new long[] { key(reader, doc, ascending, missingFirst), doc });
        }
        keyed.sort(Comparator.<long[]>comparingLong(k -> k[0]).thenComparingLong(k -> k[1]));
        return keyed.stream().limit(limit).map(k -> k[0]).toList();
    }

    private static long key(DirectoryReader reader, int doc, boolean ascending, boolean missingFirst) throws IOException {
        List<LeafReaderContext> leaves = reader.leaves();
        LeafReaderContext leaf = leaves.get(ReaderUtil.subIndex(doc, leaves));
        SortedNumericDocValues dv = DocValues.getSortedNumeric(leaf.reader(), "v");
        if (dv.advanceExact(doc - leaf.docBase) == false) {
            return missingFirst ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
        long value = dv.nextValue();
        for (int i = 1; i < dv.docValueCount(); i++) {
            long other = dv.nextValue();
            value = ascending ? Math.min(value, other) : Math.max(value, other);
        }
        return ascending ? value : ~value;
    }
}
