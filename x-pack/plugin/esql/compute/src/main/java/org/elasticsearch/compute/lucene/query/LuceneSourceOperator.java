/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.PointInSetQuery;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue.PartitioningStrategy;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Limiter;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.lucene.search.CostlyMultiTermQueries;
import org.elasticsearch.lucene.search.IndexedSpatialQueries;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.apache.lucene.search.ScoreMode.COMPLETE;
import static org.apache.lucene.search.ScoreMode.COMPLETE_NO_SCORES;
import static org.elasticsearch.compute.lucene.query.LuceneSliceQueue.PartitioningStrategy.DOC;
import static org.elasticsearch.compute.lucene.query.LuceneSliceQueue.PartitioningStrategy.SEGMENT;
import static org.elasticsearch.compute.lucene.query.LuceneSliceQueue.PartitioningStrategy.SHARD;

/**
 * Source operator that incrementally runs Lucene searches
 */
public class LuceneSourceOperator extends LuceneOperator {
    private static final Logger log = LogManager.getLogger(LuceneSourceOperator.class);

    private int remainingDocs;
    private final Limiter limiter;

    private final IntArrayPool docIdsPool;
    private int[] docIds;
    private int currentPagePos = 0;
    private DoubleVector.Builder scoreBuilder;
    private final LeafCollector leafCollector;
    private final int minPageSize;

    @Nullable
    private final MinCompetitiveQuery minCompetitiveQuery;

    public static class Factory extends LuceneOperator.Factory {
        protected final IndexedByShardId<? extends RefCounted> refCounteds;
        protected final int maxPageSize;
        protected final Limiter limiter;
        @Nullable
        private final MinCompetitiveQuery.Factory minCompetitive;

        public Factory(
            IndexedByShardId<? extends ShardContext> shardContexts,
            Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction,
            DataPartitioning dataPartitioning,
            DataPartitioning.AutoStrategy autoStrategy,
            int docThresholdForAutoStrategy,
            int taskConcurrency,
            int maxPageSize,
            int limit,
            boolean needsScore,
            LongSupplier directoryBytesRead,
            int minDocsPerSlice,
            QueryWarnings singleValueQueryWarnings
        ) {
            this(
                shardContexts,
                queryFunction,
                dataPartitioning,
                autoStrategy,
                docThresholdForAutoStrategy,
                taskConcurrency,
                maxPageSize,
                limit,
                needsScore,
                directoryBytesRead,
                minDocsPerSlice,
                singleValueQueryWarnings,
                null
            );
        }

        public Factory(
            IndexedByShardId<? extends ShardContext> shardContexts,
            Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction,
            DataPartitioning dataPartitioning,
            DataPartitioning.AutoStrategy autoStrategy,
            int docThresholdForAutoStrategy,
            int taskConcurrency,
            int maxPageSize,
            int limit,
            boolean needsScore,
            LongSupplier directoryBytesRead,
            int minDocsPerSlice,
            QueryWarnings singleValueQueryWarnings,
            @Nullable MinCompetitiveQuery.Factory minCompetitive
        ) {
            super(
                shardContexts,
                queryFunction,
                dataPartitioning,
                dataPartitioning == DataPartitioning.AUTO ? autoStrategy.pickStrategy(limit) : (ctx, q) -> {
                    throw new UnsupportedOperationException("locked in " + dataPartitioning);
                },
                docThresholdForAutoStrategy,
                taskConcurrency,
                limit,
                needsScore,
                shardContext -> needsScore ? COMPLETE : COMPLETE_NO_SCORES,
                directoryBytesRead,
                minDocsPerSlice,
                singleValueQueryWarnings
            );
            this.refCounteds = shardContexts;
            this.maxPageSize = maxPageSize;
            // TODO: use a single limiter for multiple stage execution
            this.limiter = limit == NO_LIMIT ? Limiter.NO_LIMIT : new Limiter(limit);
            this.minCompetitive = minCompetitive;
        }

        @Override
        public SourceOperator get(DriverContext driverContext) {
            return new LuceneSourceOperator(
                refCounteds,
                driverContext,
                maxPageSize,
                sliceQueue,
                limit,
                limiter,
                needsScore,
                directoryBytesRead,
                singleValueQueryWarnings,
                minCompetitive,
                false
            );
        }

        public int maxPageSize() {
            return maxPageSize;
        }

        @Override
        public String describe() {
            return "LuceneSourceOperator[dataPartitioning = "
                + dataPartitioning
                + ", maxPageSize = "
                + maxPageSize
                + ", limit = "
                + limit
                + ", needsScore = "
                + needsScore
                + "]";
        }

        /**
         * The {@link DataPartitioning.AutoStrategy#DEFAULT default} strategy, without a cost threshold: a no-limit scan
         * parallelizes with {@link PartitioningStrategy#DOC} unless costly, a limited scan keeps the low-overhead
         * {@link PartitioningStrategy#SHARD}. The production non-time-series source uses {@link #autoStrategy(long, boolean, boolean)}
         * instead, which also folds cheap no-limit scans onto {@link PartitioningStrategy#SEGMENT}.
         */
        public static BiFunction<ShardContext, Query, PartitioningStrategy> autoStrategy(int limit) {
            return limit == NO_LIMIT ? Factory::highSpeedAutoStrategy : Factory::lowOverheadAutoStrategy;
        }

        /**
         * Cost-aware {@link DataPartitioning#AUTO} strategy for the unsorted source. A no-limit scan (e.g. {@code STATS})
         * visits every matching doc, so it shares the {@link #autoPartitioning} rule with count and TopN: costly →
         * SEGMENT, cheap ({@code cost < minCostForDoc}) → SEGMENT, else DOC. Exception: see
         * {@link #unlimitedScanAutoStrategy}.
         * <p>
         * A query with a {@code limit} keeps {@link PartitioningStrategy#SHARD} unless it is a guaranteed full scan:
         * costly-to-build clauses (BKD point ranges, multi-term) keep {@code SHARD} because a single shard-level walk
         * beats rebuilding scorers per segment when the limit fires early. Indexed spatial filters (geo and cartesian
         * distance and geometry queries) keep {@code SHARD} for the same reason, but only on this branch: their scorers
         * walk a BKD tree, and recording them in {@link #isCostlyToBuildScorer} would force a no-limit scan onto
         * {@link PartitioningStrategy#SEGMENT}. {@link org.apache.lucene.search.MatchAllDocsQuery} and
         * {@link org.apache.lucene.search.MatchNoDocsQuery} keep {@code SHARD}; cheap filters (cost below
         * {@code minCostForDoc}) keep {@code SHARD}. Only a scan-heavy filter with {@code cost ≥ minCostForDoc} (e.g. a
         * doc-values-only field with no BKD index) is promoted to {@link PartitioningStrategy#DOC}, because those scans
         * visit {@code ~maxDoc} regardless of match density and the limit is never reached early.
         */
        public static DataPartitioning.AutoStrategy autoStrategy(long minCostForDoc, boolean narrowRows, boolean wideRowsOptIn) {
            return limit -> limit == NO_LIMIT
                ? (ctx, query) -> unlimitedScanAutoStrategy(ctx, query, minCostForDoc, narrowRows, wideRowsOptIn)
                : (ctx, query) -> limitedScanAutoStrategy(ctx, query, minCostForDoc);
        }

        /**
         * Estimated bytes per row (loaded fields and {@code EVAL}s before the first aggregation) from which a scan has wide
         * rows. About ten keyword fields. Every DOC slice sets up its readers for each of those fields, so DOC costs several
         * times the CPU for wide rows and stops paying once SEGMENT has a few big segments to run.
         */
        public static final int WIDE_ROW_ESTIMATED_BYTES = 512;

        /**
         * A filter with point clauses goes to {@link PartitioningStrategy#DOC} when one segment alone is estimated to
         * match this many minimum-size slices ({@code minCostForDoc} docs each). Fixed, so it does not depend on the core
         * count.
         */
        public static final int POINT_RANGE_MIN_SLICES = 10;

        /**
         * The no-limit branch of {@link #autoStrategy(long, boolean, boolean)}. A costly clause sends
         * {@link #autoPartitioning} to SEGMENT, which sizes slices by segment docs, not matching docs, so matches in few
         * segments land on one driver. DOC splits finer but rebuilds a segment's scorer in every slice, so it is used only
         * when the rows are narrow and {@link #pointClausesFillSegment}, or when {@code wideRowsOptIn} is set: the caller
         * then knows each match is expensive enough to outweigh the extra CPU.
         * <p>
         * A point clause under {@code MUST_NOT} is not costly here. It only removes docs from the scan that the other clauses
         * define, and in a measured scan DOC cost no more CPU with such a clause than without it, so a query that is costly
         * only that way follows the cost threshold.
         */
        private static PartitioningStrategy unlimitedScanAutoStrategy(
            ShardContext ctx,
            Query query,
            long minCostForDoc,
            boolean narrowRows,
            boolean wideRowsOptIn
        ) {
            boolean costly = containsCostlyClause(query, false);
            if (costly && (wideRowsOptIn || (narrowRows && pointClausesFillSegment(ctx, query, minCostForDoc * POINT_RANGE_MIN_SLICES)))) {
                return DOC;
            }
            return autoPartitioning(ctx, query, DOC, minCostForDoc, SEGMENT, costly);
        }

        /**
         * {@code true} if the query has a point clause (a range on a date or number, a point set) and one segment alone is
         * estimated to match {@code bar} docs for its required clauses, like a time window in the newest segment. Costly
         * multi-term clauses (a terms filter, wildcard) are left out of the estimate, as probing them enumerates the terms of
         * every segment. Clauses that are not required, such as {@code SHOULD} and {@code MUST_NOT}, are ignored.
         */
        private static boolean pointClausesFillSegment(ShardContext ctx, Query query, long bar) {
            List<Query> required = new ArrayList<>();
            boolean[] hasPointClause = { false };
            query.visit(new QueryVisitor() {
                @Override
                public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
                    return occur == BooleanClause.Occur.MUST || occur == BooleanClause.Occur.FILTER ? this : QueryVisitor.EMPTY_VISITOR;
                }

                @Override
                public void consumeTerms(Query q, Term... terms) {
                    add(q);
                }

                @Override
                public void consumeTermsMatching(Query q, String field, Supplier<ByteRunAutomaton> automaton) {
                    add(q);
                }

                @Override
                public void visitLeaf(Query q) {
                    add(q);
                }

                private void add(Query q) {
                    if (CostlyMultiTermQueries.isCostlyMultiTermQuery(q) == false) {
                        required.add(q);
                        hasPointClause[0] |= q instanceof PointRangeQuery || q instanceof PointInSetQuery;
                    }
                }
            });
            if (hasPointClause[0] == false) {
                return false;
            }
            BooleanQuery.Builder probe = new BooleanQuery.Builder();
            for (Query q : required) {
                probe.add(q, BooleanClause.Occur.FILTER);
            }
            try {
                return anyLeafCostAtLeast(ctx, ctx.searcher().rewrite(probe.build()), bar);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        private static PartitioningStrategy limitedScanAutoStrategy(ShardContext ctx, Query query, long minCostForDoc) {
            // Indexed spatial scorers walk the BKD tree inside scorerSupplier.get(). A DOC split repeats that walk
            // per slice, which is slower when LIMIT matches early. Keep those queries on SHARD without marking them
            // costly: the no-limit path still parallelizes a large circle with DOC.
            if (containsCostlyClause(query) || IndexedSpatialQueries.containsIndexedSpatialQuery(query)) {
                return SHARD;
            }
            Query unwrapped = unwrapQuery(query);
            if (unwrapped instanceof MatchAllDocsQuery || unwrapped instanceof MatchNoDocsQuery) {
                return SHARD;
            }
            try {
                return queryCost(ctx, query, minCostForDoc) < minCostForDoc ? SHARD : DOC;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        /**
         * Use the {@link PartitioningStrategy#SHARD} strategy because
         * it has the lowest overhead. Used when there is a {@code limit} on the operator
         * because that's for cases like {@code FROM foo | LIMIT 10} or
         * {@code FROM foo | WHERE a == 1 | LIMIT 10} when the {@code WHERE} can be pushed
         * to Lucene. In those cases we're better off with the lowest overhead we can
         * manage - and that's {@link PartitioningStrategy#SHARD}.
         */
        private static PartitioningStrategy lowOverheadAutoStrategy(ShardContext ctx, Query query) {
            return SHARD;
        }

        /**
         * The no-limit branch of {@link #autoStrategy(int)}: parallelize the full scan with {@link PartitioningStrategy#DOC}
         * unless a clause is costly to build ({@link PartitioningStrategy#SEGMENT}); {@link MatchAllDocsQuery} → DOC,
         * {@link MatchNoDocsQuery} → SHARD. Unlike {@link #autoPartitioning} this applies no cost threshold.
         */
        private static PartitioningStrategy highSpeedAutoStrategy(ShardContext ctx, Query query) {
            Query unwrapped = unwrapQuery(query);
            if (unwrapped instanceof MatchAllDocsQuery) {
                return DOC;
            }
            if (unwrapped instanceof MatchNoDocsQuery) {
                return SHARD;
            }
            return containsCostlyClause(query) ? SEGMENT : DOC;
        }

        /**
         * Shared {@link DataPartitioning#AUTO} decision for the "cheap scorer, parallelize the scan" operators that visit
         * every matching doc: the no-limit unsorted source ({@code STATS}), the count ({@link LuceneCountOperator}) and
         * the field-sorted TopN ({@link LuceneTopNSourceOperator}). They all protect against the same two things:
         * <ul>
         *     <li>a costly-to-build clause (point range, multi-term) whose full-segment scorer a sub-segment DOC slice
         *         would rebuild → {@link PartitioningStrategy#SEGMENT};</li>
         *     <li>a query too cheap ({@code cost < minCostForDoc}) to amortize DOC's per-slice overhead → {@code cheap}.</li>
         * </ul>
         * Otherwise the scan is heavy enough to parallelize → {@link PartitioningStrategy#DOC}. The source's implicit-limit
         * case is <em>not</em> routed here: it early-terminates after {@code N} matches, so the cost isn't the right signal.
         *
         * @param matchAll outcome for a root {@link MatchAllDocsQuery}: SHARD when the match set needs no scan (count is
         *                 {@code maxDoc}), DOC when it must be fully scanned (a field sort, or a no-limit scan)
         * @param cheap    outcome below {@code minCostForDoc} (and for an empty {@link MatchNoDocsQuery})
         */
        static PartitioningStrategy autoPartitioning(
            ShardContext ctx,
            Query query,
            PartitioningStrategy matchAll,
            long minCostForDoc,
            PartitioningStrategy cheap
        ) {
            return autoPartitioning(ctx, query, matchAll, minCostForDoc, cheap, containsCostlyClause(query));
        }

        /** The same, with {@code costly} decided by the caller. */
        private static PartitioningStrategy autoPartitioning(
            ShardContext ctx,
            Query query,
            PartitioningStrategy matchAll,
            long minCostForDoc,
            PartitioningStrategy cheap,
            boolean costly
        ) {
            Query unwrapped = unwrapQuery(query);
            if (unwrapped instanceof MatchAllDocsQuery) {
                return matchAll;
            }
            if (unwrapped instanceof MatchNoDocsQuery) {
                return cheap;
            }
            if (costly) {
                return SEGMENT;
            }
            try {
                return queryCost(ctx, query, minCostForDoc) < minCostForDoc ? cheap : DOC;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        /**
         * Sum of the per-leaf {@link org.apache.lucene.search.ScorerSupplier#cost()} for {@code query}, short-circuiting
         * once it reaches {@code ceiling} (callers only need to know whether it clears the threshold). Tells a scan-heavy
         * query — a doc-values-only filter reports ~{@code maxDoc} — from a cheap indexed lookup that skips to its matches.
         */
        static long queryCost(ShardContext ctx, Query query, long ceiling) throws IOException {
            Weight weight = costProbeWeight(ctx, query);
            long cost = 0;
            for (LeafReaderContext leaf : ctx.searcher().getIndexReader().leaves()) {
                var scorerSupplier = weight.scorerSupplier(leaf);
                if (scorerSupplier != null) {
                    cost += scorerSupplier.cost();
                    if (cost >= ceiling) {
                        break;
                    }
                }
            }
            return cost;
        }

        /**
         * {@code true} if a single segment is estimated to match at least {@code threshold} docs. {@link #queryCost}
         * sums over segments instead.
         */
        static boolean anyLeafCostAtLeast(ShardContext ctx, Query query, long threshold) throws IOException {
            Weight weight = costProbeWeight(ctx, query);
            for (LeafReaderContext leaf : ctx.searcher().getIndexReader().leaves()) {
                var scorerSupplier = weight.scorerSupplier(leaf);
                if (scorerSupplier != null && scorerSupplier.cost() >= threshold) {
                    return true;
                }
            }
            return false;
        }

        private static Weight costProbeWeight(ShardContext ctx, Query query) throws IOException {
            // Use an uncached weight so this cost probe doesn't count the query against the caching policy.
            // Query#createWeight requires a rewritten query (the slice queue rewrites before picking).
            assert query == ctx.searcher().rewrite(query) : "query must be rewritten before createWeight: " + query;
            return query.createWeight(ctx.searcher(), COMPLETE_NO_SCORES, 1f);
        }

        /**
         * Walk the full query tree and return {@code true} if any sub-query is costly to build a
         * scorer for. Uses a {@link QueryVisitor}, so this handles arbitrary nesting:
         * {@code BooleanQuery} (incl. {@code MUST_NOT} clauses), {@code IndexOrDocValuesQuery},
         * {@code DisjunctionMaxQuery}, and any other compound structure that Lucene knows how to
         * walk via {@link Query#visit}.
         */
        static boolean containsCostlyClause(Query query) {
            return containsCostlyClause(query, true);
        }

        /**
         * As {@link #containsCostlyClause(Query)}, but with {@code countNegatedPoints} {@code false} a point clause under
         * {@code MUST_NOT} is left out. A costly multi-term clause under {@code MUST_NOT} still counts.
         */
        static boolean containsCostlyClause(Query query, boolean countNegatedPoints) {
            return containsClause(
                query,
                Factory::isCostlyToBuildScorer,
                countNegatedPoints ? Factory::isCostlyToBuildScorer : CostlyMultiTermQueries::isCostlyMultiTermQuery
            );
        }

        /** {@code true} if {@code predicate} matches any sub-query, or {@code negated} matches one under {@code MUST_NOT}. */
        private static boolean containsClause(Query query, Predicate<Query> predicate, Predicate<Query> negated) {
            boolean[] found = { false };
            query.visit(clauseFinder(predicate, negated, found));
            return found[0];
        }

        private static QueryVisitor clauseFinder(Predicate<Query> predicate, Predicate<Query> negated, boolean[] found) {
            return new QueryVisitor() {
                @Override
                public void consumeTerms(Query q, Term... terms) {
                    if (predicate.test(q)) {
                        found[0] = true;
                    }
                }

                @Override
                public void consumeTermsMatching(Query q, String field, Supplier<ByteRunAutomaton> automaton) {
                    if (predicate.test(q)) {
                        found[0] = true;
                    }
                }

                @Override
                public void visitLeaf(Query q) {
                    if (predicate.test(q)) {
                        found[0] = true;
                    }
                }

                @Override
                public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
                    if (predicate.test(parent)) {
                        found[0] = true;
                    }
                    // Visit every branch including MUST_NOT, where everything below is negated. A costly negated clause
                    // still has to be resolved at scorer-build time.
                    return occur == BooleanClause.Occur.MUST_NOT ? clauseFinder(negated, negated, found) : this;
                }
            };
        }

        static boolean isCostlyToBuildScorer(Query query) {
            return CostlyMultiTermQueries.isCostlyMultiTermQuery(query)
                || query instanceof PointRangeQuery
                || query instanceof PointInSetQuery;
        }

        static Query unwrapQuery(Query query) {
            while (true) {
                switch (query) {
                    case BoostQuery q: {
                        query = q.getQuery();
                        break;
                    }
                    case ConstantScoreQuery q: {
                        query = q.getQuery();
                        break;
                    }
                    default:
                        return query;
                }
            }
        }
    }

    @SuppressWarnings("this-escape")
    public LuceneSourceOperator(
        IndexedByShardId<? extends RefCounted> refCounteds,
        DriverContext driverContext,
        int maxPageSize,
        LuceneSliceQueue sliceQueue,
        int limit,
        Limiter limiter,
        boolean needsScore,
        LongSupplier directoryBytesRead,
        QueryWarnings singleValueQueryWarnings,
        @Nullable MinCompetitiveQuery.Factory minCompetitive,
        boolean reuseScorers
    ) {
        super(refCounteds, driverContext, maxPageSize, sliceQueue, directoryBytesRead, singleValueQueryWarnings, reuseScorers);
        this.minPageSize = Math.max(1, maxPageSize / 2);
        this.remainingDocs = limit;
        this.limiter = limiter;
        int estimatedSize = Math.min(limit, maxPageSize);
        boolean success = false;
        try {
            if (needsScore) {
                scoreBuilder = blockFactory.newDoubleVectorBuilder(estimatedSize);
                this.leafCollector = new ScoringCollector();
            } else {
                scoreBuilder = null;
                this.leafCollector = new LimitingCollector();
            }
            this.docIdsPool = new IntArrayPool(blockFactory.breaker());
            this.minCompetitiveQuery = minCompetitive == null ? null : minCompetitive.build(blockFactory);
            success = true;
        } finally {
            if (success == false) {
                close();
            }
        }
    }

    /**
     * Collects doc ids into {@link #docIds} until the limit is exhausted. The unchecked {@code docIds} writes are safe
     * because {@link LuceneScorer#scoreNextRange} clamps every scored window to {@code maxPageSize - currentPagePos} docs
     * and bulk scorers only deliver docs within the requested window.
     *
     * <p>The bulk methods do not delegate to {@link #collect(int)}; subclasses that override it to do per-document work
     * must override {@link #collectRange} and {@link #collect(DocIdStream)} too, as {@link ScoringCollector} does.
     */
    class LimitingCollector implements LeafCollector {
        @Override
        public void setScorer(Scorable scorer) {}

        @Override
        public void collect(int doc) throws IOException {
            if (remainingDocs > 0) {
                --remainingDocs;
                docIds[currentPagePos++] = doc;
            } else {
                throw new CollectionTerminatedException();
            }
        }

        @Override
        public void collectRange(int min, int max) throws IOException {
            // Only the limit can cut the range short; the window is already clamped to the docIds capacity.
            final int len = Math.min(max - min, remainingDocs);
            final int pos = currentPagePos;
            for (int i = 0; i < len; i++) {
                docIds[pos + i] = min + i;
            }
            currentPagePos = pos + len;
            remainingDocs -= len;
            if (len < max - min) {
                throw new CollectionTerminatedException();
            }
        }

        @Override
        public void collect(DocIdStream stream) throws IOException {
            if (currentPagePos == 0) {
                // intoArray writes from index 0 and may leave a tail in the stream for the loop below.
                int n = stream.intoArray(docIds);
                if (n > remainingDocs) {
                    currentPagePos = remainingDocs;
                    remainingDocs = 0;
                    throw new CollectionTerminatedException();
                }
                currentPagePos = n;
                remainingDocs -= n;
            }
            stream.forEach(doc -> {
                if (remainingDocs > 0) {
                    --remainingDocs;
                    docIds[currentPagePos++] = doc;
                } else {
                    throw new CollectionTerminatedException();
                }
            });
        }

        @Override
        public DocIdSetIterator competitiveIterator() throws IOException {
            return minCompetitiveQuery == null ? null : minCompetitiveQuery.disi();
        }
    }

    final class ScoringCollector extends LuceneSourceOperator.LimitingCollector {
        private Scorable scorable;

        @Override
        public void setScorer(Scorable scorer) {
            this.scorable = scorer;
        }

        @Override
        public void collect(int doc) throws IOException {
            super.collect(doc);
            scoreBuilder.appendDouble(scorable.score());
        }

        // The bulk methods must collect per document so that scoreBuilder stays in sync with docIds. Bulk scorers normally
        // only use them when scores aren't needed, but restoring the per-document loop here keeps this collector correct if
        // one ever does.

        @Override
        public void collectRange(int min, int max) throws IOException {
            for (int doc = min; doc < max; doc++) {
                collect(doc);
            }
        }

        @Override
        public void collect(DocIdStream stream) throws IOException {
            stream.forEach(this::collect);
        }
    }

    @Override
    public boolean isFinished() {
        return doneCollecting || (currentPagePos == 0 && limiter.remaining() == 0);
    }

    @Override
    public void finish() {
        doneCollecting = true;
    }

    @Override
    public Page getCheckedOutput() throws IOException {
        if (isFinished()) {
            return null;
        }
        long start = System.nanoTime();
        try {
            final LuceneScorer scorer = getCurrentOrLoadNextScorer();
            if (scorer == null) {
                assert doneCollecting == false || currentPagePos == 0 : "finished with " + currentPagePos + " buffered docs";
                return null;
            }
            if (docIds == null) {
                docIds = docIdsPool.getOrAllocate(maxPageSize);
            }
            final int remainingDocsStart = remainingDocs = limiter.remaining();
            if (remainingDocsStart == 0) {
                // Another driver exhausted the shared limit; nothing left to collect, only the buffered docs to emit (see isFinished).
                doneCollecting = true;
                scorer.markAsDone();
            } else {
                if (minCompetitiveQuery != null) {
                    minCompetitiveQuery.update(scorer.shardContext(), scorer.leafReaderContext());
                }
                try {
                    scorer.scoreNextRange(
                        leafCollector,
                        scorer.leafReaderContext().reader().getLiveDocs(),
                        // Note: if (maxPageSize - currentPagePos) is a small "remaining" interval, this could lead to slow collection with
                        // a highly selective filter. Having a large "enough" difference between max- and minPageSize (and thus
                        // currentPagePos) alleviates this issue.
                        maxPageSize - currentPagePos
                    );
                } catch (CollectionTerminatedException ex) {
                    // The leaf collector terminated the execution
                    doneCollecting = true;
                    scorer.markAsDone();
                }
            }
            final int collectedDocs = remainingDocsStart - remainingDocs;
            final int discardedDocs = collectedDocs - limiter.tryAccumulateHits(collectedDocs);
            Page page = null;
            if (currentPagePos >= minPageSize || scorer.isDone() || (remainingDocs = limiter.remaining()) == 0) {
                IntVector shard = null;
                IntVector leaf = null;
                IntVector docs = null;
                int metadataBlocks = numMetadataBlocks();
                Block[] blocks = new Block[1 + metadataBlocks + scorer.tags().size()];
                currentPagePos -= discardedDocs;
                try {
                    int shardId = scorer.shardContext().index();
                    shard = blockFactory.newConstantIntVector(shardId, currentPagePos);
                    leaf = blockFactory.newConstantIntVector(scorer.leafReaderContext().ord, currentPagePos);
                    docs = buildDocsVector();
                    int b = 0;
                    blocks[b++] = new DocVector(refCounteds, shard, leaf, docs, DocVector.config().singleSegmentNonDecreasing(true))
                        .asBlock();
                    shard = null;
                    leaf = null;
                    docs = null;
                    buildMetadataBlocks(blocks, b, currentPagePos);
                    b += metadataBlocks;
                    for (Object e : scorer.tags()) {
                        blocks[b++] = BlockUtils.constantBlock(blockFactory, e, currentPagePos);
                    }
                    page = new Page(currentPagePos, blocks);
                    shardRowsEmitted[shardId] += page.getPositionCount();
                } finally {
                    if (page == null) {
                        Releasables.closeExpectNoException(shard, leaf, docs, Releasables.wrap(blocks));
                    }
                }
                currentPagePos = 0;
            }
            return page;
        } finally {
            processingNanos += System.nanoTime() - start;
        }
    }

    private IntVector buildDocsVector() {
        final var docIds = this.docIds;
        this.docIds = null;
        final var arrayPool = this.docIdsPool; // avoid holding reference to this
        final IntVector docs = blockFactory.newIntArrayVector(docIds, currentPagePos);
        docs.attachReleasable(() -> arrayPool.put(docIds));
        return docs;
    }

    private DoubleVector buildScoresVector(int upToPositions) {
        final DoubleVector scores = scoreBuilder.build();
        assert scores.getPositionCount() >= upToPositions : scores.getPositionCount() + " < " + upToPositions;
        if (scores.getPositionCount() == upToPositions) {
            return scores;
        }
        try (scores) {
            try (var slice = blockFactory.newDoubleVectorBuilder(upToPositions)) {
                for (int i = 0; i < upToPositions; i++) {
                    slice.appendDouble(scores.getDouble(i));
                }
                return slice.build();
            }
        }
    }

    protected int numMetadataBlocks() {
        return scoreBuilder != null ? 1 : 0;
    }

    protected void buildMetadataBlocks(Block[] blocks, int offset, int currentPagePos) {
        if (scoreBuilder != null) {
            blocks[offset] = buildScoresVector(currentPagePos).asBlock();
            scoreBuilder = blockFactory.newDoubleVectorBuilder(Math.min(remainingDocs, maxPageSize));
        }
    }

    @Override
    public void additionalClose() {
        Releasables.close(scoreBuilder, docIdsPool, minCompetitiveQuery);
    }

    @Override
    protected void describe(StringBuilder sb) {
        sb.append(", remainingDocs = ").append(remainingDocs);
    }

    @Override
    protected MinCompetitiveQuery.Status minCompetitiveStatus() {
        return minCompetitiveQuery == null ? null : minCompetitiveQuery.status();
    }

    private static class IntArrayPool implements Releasable {
        private int[] pool;
        private long usedBytes;
        private final CircuitBreaker breaker;

        IntArrayPool(CircuitBreaker breaker) {
            this.breaker = breaker;
        }

        int[] getOrAllocate(int size) {
            int[] arr = this.pool;
            this.pool = null;
            if (arr == null || arr.length < size) {
                final long newBytes = RamUsageEstimator.alignObjectSize(
                    (long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) Integer.BYTES * size
                );
                if (newBytes > usedBytes) {
                    breaker.addEstimateBytesAndMaybeBreak(newBytes - usedBytes, "int[]");
                    usedBytes = newBytes;
                }
                arr = new int[size];
            }
            return arr;
        }

        void put(int[] arr) {
            // the pool can be tolerated with races, where we just allocate a new array
            this.pool = arr;
        }

        @Override
        public void close() {
            breaker.addWithoutBreaking(-usedBytes);
        }
    }
}
