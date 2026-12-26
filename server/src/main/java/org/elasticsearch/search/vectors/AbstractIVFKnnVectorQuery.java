/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.vectors;

import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.internal.hppc.IntObjectHashMap;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.KnnCollector;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TaskExecutor;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopDocsCollector;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.knn.KnnCollectorManager;
import org.apache.lucene.search.knn.KnnSearchStrategy;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.IOConsumer;
import org.apache.lucene.util.IOSupplier;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.codec.vectors.cluster.BulkNeighborQueue;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFSegmentScan;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfQueryConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.lucene.store.ThreadConfinedArena;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.profile.query.QueryProfiler;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.function.LongSupplier;

/**
 * Base class for IVF kNN vector queries. {@link #k} is the final result size (after any outer rescore) - callers
 * must pass the user's {@code k}, never a pre-oversampled one, because this class expands the candidate pool
 * itself from the per-segment oversample resolved by {@link IvfQueryConfigResolver#resolve}.
 * Each implementation should also register to {@code IVFKnnQueryFactory#cloneWithParams} to ensure that post-filtering
 * is properly supported.
 */
abstract class AbstractIVFKnnVectorQuery extends Query implements QueryProfilerProvider, PostFilterableKnnQuery {

    static final TopDocs NO_RESULTS = TopDocsCollector.EMPTY_TOPDOCS;

    protected final String field;
    protected final float providedVisitRatio;
    protected final int k;
    protected final int numCands;
    protected final Query filter;
    /**
     * True when this instance is a post-filter delegate or retry rather than the query the user asked for.
     * Such instances exist to produce an approximate candidate pool for {@link PostFilterKnnQuery} to filter,
     * so {@link #rewrite} stashes the raw per-leaf candidates and skips the auto-calibrate exact rescore -
     * the orchestrator applies it after filtering instead, via {@link #finalizeTopK}. Note the oversample
     * <em>expansion</em> is not skipped: the enlarged pool is exactly what gets filtered.
     */
    protected final boolean postFilterDelegate;
    protected int vectorOpsCount;
    protected final IvfQueryConfigResolver ivfQueryConfigResolver;

    // Stashed during rewrite() so the post-filter orchestrator can read back the raw per-leaf
    // candidates without re-running: one TopDocs per leaf, doc ids already shifted to global by
    // keepBestCopies (buildPerLeafCandidates regroups them by leaf via ReaderUtil.subIndex).
    // Only populated for a delegate - nothing reads them otherwise, and retaining
    // them would keep the pool and the reader's leaf contexts alive for the whole search context.
    private List<LeafReaderContext> leaves;
    private TopDocs[] rawPerLeafResults;

    protected AbstractIVFKnnVectorQuery(
        String field,
        float visitRatio,
        int k,
        int numCands,
        Query filter,
        IvfQueryConfigResolver ivfQueryConfigResolver
    ) {
        this(field, visitRatio, k, numCands, filter, ivfQueryConfigResolver, false);
    }

    protected AbstractIVFKnnVectorQuery(
        String field,
        float visitRatio,
        int k,
        int numCands,
        Query filter,
        IvfQueryConfigResolver ivfQueryConfigResolver,
        boolean postFilterDelegate
    ) {
        if (k < 1) {
            throw new IllegalArgumentException("k must be at least 1, got: " + k);
        }
        if (visitRatio < 0.0f || visitRatio > 1.0f) {
            throw new IllegalArgumentException("visitRatio must be between 0.0 and 1.0 (both inclusive), got: " + visitRatio);
        }
        if (numCands < k) {
            throw new IllegalArgumentException("numCands must be at least k, got: " + numCands);
        }
        this.field = field;
        this.providedVisitRatio = visitRatio;
        this.k = k;
        this.filter = filter;
        this.numCands = numCands;
        this.postFilterDelegate = postFilterDelegate;
        this.ivfQueryConfigResolver = Objects.requireNonNull(ivfQueryConfigResolver, "ivfQueryConfigResolver should not be null");
    }

    @Override
    public void visit(QueryVisitor visitor) {
        if (visitor.acceptField(field)) {
            visitor.visitLeaf(this);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        AbstractIVFKnnVectorQuery that = (AbstractIVFKnnVectorQuery) o;
        return k == that.k
            && numCands == that.numCands
            && postFilterDelegate == that.postFilterDelegate
            && Objects.equals(field, that.field)
            && Objects.equals(filter, that.filter)
            && Objects.equals(providedVisitRatio, that.providedVisitRatio)
            && Objects.equals(ivfQueryConfigResolver, that.ivfQueryConfigResolver);
    }

    @Override
    public int hashCode() {
        return Objects.hash(field, k, numCands, postFilterDelegate, filter, providedVisitRatio, ivfQueryConfigResolver);
    }

    @Override
    public Query rewrite(IndexSearcher indexSearcher) throws IOException {
        vectorOpsCount = 0;
        IndexReader reader = indexSearcher.getIndexReader();

        final Weight filterWeight;
        if (filter != null) {
            BooleanQuery booleanQuery = new BooleanQuery.Builder().add(filter, BooleanClause.Occur.FILTER)
                .add(new FieldExistsQuery(field), BooleanClause.Occur.FILTER)
                .build();
            Query rewritten = indexSearcher.rewrite(booleanQuery);
            if (rewritten.getClass() == MatchNoDocsQuery.class) {
                return rewritten;
            }
            filterWeight = indexSearcher.createWeight(rewritten, ScoreMode.COMPLETE_NO_SCORES, 1f);
        } else {
            filterWeight = null;
        }

        TaskExecutor taskExecutor = indexSearcher.getTaskExecutor();
        List<LeafReaderContext> leafReaderContexts = reader.leaves();
        if (postFilterDelegate) {
            this.leaves = leafReaderContexts;
        }

        // When providedVisitRatio is 0.0f (dynamic), the codec computes the visit ratio
        // per-segment using the Two-Signal model with segment-size awareness.
        final float visitRatio = providedVisitRatio;
        IvfSegmentConfig[] resolvedPerLeaf = new IvfSegmentConfig[leafReaderContexts.size()];
        float maxRescoreOversampleAcrossLeaves = 1f;
        int leavesWithField = 0;
        for (int i = 0; i < leafReaderContexts.size(); i++) {
            LeafReader leafReader = leafReaderContexts.get(i).reader();
            FieldInfo fieldInfo = leafReader.getFieldInfos().fieldInfo(field);
            if (fieldInfo != null) {
                resolvedPerLeaf[i] = ivfQueryConfigResolver.resolve(fieldInfo, leafReader);
                maxRescoreOversampleAcrossLeaves = Math.max(maxRescoreOversampleAcrossLeaves, resolvedPerLeaf[i].rescoreOversample());
                leavesWithField++;
            }
        }

        // a query that cannot split its leaves, or has no leaf worth splitting, is searched as without a parallel scan
        final int maxParallelTasks = ContextIndexSearcher.maximumParallelTasks(indexSearcher);
        final boolean maySplit = maxParallelTasks > 1 && canSplitLeaves() && ContextIndexSearcher.ivfParallelScanEnabled(indexSearcher);
        // Sharing a cutoff only helps when more than one leaf, or the parts of a split leaf, can search. The parts of a leaf
        // gather the best hits of all of theirs: none under a part's own cutoff is among them, so sharing it changes no hit.
        // Post-filter delegates share none, not even between the parts of a leaf: PostFilterKnnQuery reads the un-merged
        // per-leaf candidates, and those below a cutoff shared between leaves depend on leaf timing.
        final SharedMinCompetitiveScore sharedScore = (leavesWithField > 1 || maySplit) && postFilterDelegate == false
            ? new SharedMinCompetitiveScore()
            : null;
        // Also shared by the named slices a sliced query searches within a single leaf, so created even when only one
        // leaf has the field. Formats that do not transform the query, and byte queries, leave it unused, which costs
        // only this allocation.
        final QueryTransformCache queryTransformCache = QueryTransformCache.perQuery();
        final int maxLeafBudget = leafCollectorBudget(maxRescoreOversampleAcrossLeaves);

        List<LeafInput> leafInputs = new ArrayList<>(leafReaderContexts.size());
        for (int i = 0; i < leafReaderContexts.size(); i++) {
            LeafReaderContext context = leafReaderContexts.get(i);
            IvfSegmentConfig resolved = resolvedPerLeaf[i];

            if (resolved == null) {
                // No FieldInfo for the field, so the segment has no vectors and cannot return hits.
                // It is still listed, with no collector manager, so perLeafResults stays aligned with leaf ordinals.
                leafInputs.add(new LeafInput(context, null, false));
                continue;
            }

            // A leaf's cutoff is only safe to share if at least mergeK unique docs score above it. Overspill duplicates can fill
            // part of a queue, so only leaves with the largest budget guarantee that. A smaller leaf's cutoff would make other leaves
            // drop docs that belong in the merged top mergeK, so those leaves only read the shared cutoff.
            int leafBudget = leafCollectorBudget(resolved.rescoreOversample());
            SharedMinCompetitiveScore leafSharedScore = sharedScore == null || leafBudget >= maxLeafBudget
                ? sharedScore
                : sharedScore.readOnly();
            IVFCollectorManager knnCollectorManagerForSegment = getKnnCollectorManager(leafBudget, leafSharedScore, queryTransformCache);

            // Preconditioning might differ per segment when they are calibrated, so, potentially,
            // each carries its own preconditioner. The transform is therefore applied inside
            // getLeafResults against that segment's own preconditioner, producing a segment-local
            // query. The shared query field is never mutated, so segments that disagree on
            // preconditioning (and the exact-rescore query) each see the correct vector.
            final boolean usePrecondition = resolved.usePrecondition();
            leafInputs.add(new LeafInput(context, knnCollectorManagerForSegment, usePrecondition));
        }

        final IVFParallelScan parallelScan = maySplit
            ? new IVFParallelScan(
                this,
                filterWeight,
                visitRatio,
                leafInputs,
                maxParallelTasks,
                ContextIndexSearcher.ivfParallelScanMinVectorsToScorePerPart(indexSearcher),
                ContextIndexSearcher.getLeafCharger(indexSearcher)
            )
            : null;
        TopDocs[] perLeafResults = parallelScan != null && parallelScan.splitsALeaf()
            ? parallelScan.search(taskExecutor)
            : searchLeaves(taskExecutor, filterWeight, visitRatio, leafInputs);
        if (postFilterDelegate) {
            this.rawPerLeafResults = perLeafResults;
        }

        final int mergeK = leafReaderContexts.isEmpty() ? k : IvfSegmentConfig.shardMergeBudget(k, maxRescoreOversampleAcrossLeaves);
        TopDocs topK = mergeLeafResults(mergeK, perLeafResults);
        vectorOpsCount = (int) topK.totalHits.value();
        if (topK.scoreDocs.length == 0) {
            return Queries.NO_DOCS_INSTANCE;
        }
        Query approxTopN = new KnnScoreDocQuery(topK.scoreDocs, reader);
        // A post-filter delegate's pool is filtered before it is scored, so rescoring here would be thrown
        // away: PostFilterKnnQuery applies the exact pass afterwards through finalizeTopK instead.
        if (ivfQueryConfigResolver.isAutoCalibrate() && postFilterDelegate == false) {
            Query rescoreQuery = getAutoRescoreQuery(indexSearcher, approxTopN, k, mergeK);
            if (rescoreQuery != null) {
                // The rescore query is never profiled, so count its exact comparisons here.
                vectorOpsCount += topK.scoreDocs.length;
            }
            return rescoreQuery;
        }
        return approxTopN;
    }

    /**
     * Returns a query that exact-rescores the top {@code rescoreK} of {@code approxTopN} down to
     * {@code finalK}, using this query's own (raw, un-preconditioned) vector. Implementations can return
     * {@code null} when rescoring is unavailable.
     * <p>
     * Called from {@link #rewrite} for ordinary auto-calibrated queries and from {@link #finalizeTopK} for
     * post-filter delegates, where the pool has already been filtered.
     */
    abstract Query getAutoRescoreQuery(IndexSearcher indexSearcher, Query approxTopN, int finalK, int rescoreK);

    private TopDocs mergeLeafResults(int mergeK, TopDocs[] perLeafResults) {
        BulkNeighborQueue mergeQueue = BulkNeighborQueue.forMerging(mergeK);
        long totalHitsValue = 0;
        TotalHits.Relation relation = TotalHits.Relation.EQUAL_TO;
        for (TopDocs topDocs : perLeafResults) {
            totalHitsValue += topDocs.totalHits.value();
            if (topDocs.totalHits.relation() == TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO) {
                relation = TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO;
            }
            if (topDocs.scoreDocs.length == 0) {
                continue;
            }
            int count = topDocs.scoreDocs.length;
            int[] docs = new int[count];
            float[] scores = new float[count];
            float bestScore = Float.NEGATIVE_INFINITY;
            for (int i = 0; i < count; i++) {
                ScoreDoc scoreDoc = topDocs.scoreDocs[i];
                docs[i] = scoreDoc.doc;
                scores[i] = scoreDoc.score;
                if (scoreDoc.score > bestScore) {
                    bestScore = scoreDoc.score;
                }
            }
            mergeQueue.insertWithOverflowBulk(docs, scores, count, bestScore);
        }
        ScoreDoc[] mergedScoreDocs = new ScoreDoc[mergeQueue.size()];
        int[] index = new int[] { mergedScoreDocs.length - 1 };
        mergeQueue.drain(
            encoded -> mergedScoreDocs[index[0]--] = new ScoreDoc(mergeQueue.decodeNodeId(encoded), mergeQueue.decodeScore(encoded))
        );
        return new TopDocs(new TotalHits(totalHitsValue, relation), mergedScoreDocs);
    }

    /** What {@link #rewrite} prepares for one leaf. The collector manager is null if the leaf has no vectors for the field. */
    record LeafInput(LeafReaderContext ctx, @Nullable IVFCollectorManager collectorManager, boolean usePrecondition) {}

    /** One task per leaf, each searching its whole leaf. */
    private TopDocs[] searchLeaves(TaskExecutor taskExecutor, Weight filterWeight, float visitRatio, List<LeafInput> leafInputs)
        throws IOException {
        List<Callable<TopDocs>> tasks = new ArrayList<>(leafInputs.size());
        for (LeafInput leaf : leafInputs) {
            if (leaf.collectorManager() == null) {
                tasks.add(() -> NO_RESULTS);
            } else {
                tasks.add(() -> searchLeaf(leaf, filterWeight, visitRatio));
            }
        }
        return taskExecutor.invokeAll(tasks).toArray(TopDocs[]::new);
    }

    /** Searches one leaf whole. Returns its hits with shard-wide doc ids, each doc once. */
    TopDocs searchLeaf(LeafInput leaf, Weight filterWeight, float visitRatio) throws IOException {
        TopDocs results = ThreadConfinedArena.withConfinedArena(
            () -> getLeafResults(leaf.ctx(), filterWeight, leaf.collectorManager(), visitRatio, leaf.usePrecondition())
        );
        return keepBestCopies(results, leaf.ctx().docBase);
    }

    /** Shifts a leaf's hits to shard-wide doc ids, in place, and keeps the best of a doc's SOAR copies. */
    static TopDocs keepBestCopies(TopDocs results, int docBase) {
        IntObjectHashMap<ScoreDoc> dedupByDoc = new IntObjectHashMap<>(results.scoreDocs.length * 4 / 3);
        for (ScoreDoc scoreDoc : results.scoreDocs) {
            int globalDoc = scoreDoc.doc + docBase;
            ScoreDoc existing = dedupByDoc.get(globalDoc);
            if (existing == null) {
                scoreDoc.doc = globalDoc;
                dedupByDoc.put(globalDoc, scoreDoc);
            } else if (scoreDoc.score > existing.score) {
                existing.score = scoreDoc.score;
            }
        }
        ScoreDoc[] deduplicatedScoreDocs = new ScoreDoc[dedupByDoc.size()];
        int index = 0;
        for (IntObjectHashMap.IntObjectCursor<ScoreDoc> deduplicated : dedupByDoc) {
            deduplicatedScoreDocs[index++] = deduplicated.value;
        }
        return new TopDocs(results.totalHits, deduplicatedScoreDocs);
    }

    abstract TopDocs getLeafResults(
        LeafReaderContext ctx,
        Weight filterWeight,
        IVFCollectorManager knnCollectorManager,
        float visitRatio,
        boolean usePrecondition
    ) throws IOException;

    /**
     * Whether a leaf's search may be split into parts sharing one scan, which {@link #segmentPartSearch} then sets up. A query
     * type can split if it scans a leaf once. Nested queries can too: each part keeps its best child per parent, and the scan
     * gathers them into one collector before it counts parents.
     */
    boolean canSplitLeaves() {
        return false;
    }

    /**
     * How to search a leaf's parts: {@code plan} plans the scan they share, once, before they start, and visits no posting list;
     * {@code search} runs one part. Each takes a collector of its own, whose search strategy holds the scan. Given a collector that
     * holds no scan, {@code search} searches the leaf whole, as when the plan's memory is refused.
     */
    record SegmentPartSearch(IOConsumer<KnnCollector> plan, IOConsumer<KnnCollector> search) {}

    /** Searches a leaf, or plans the scan its parts share, with the query vector for the leaf's segment. */
    @FunctionalInterface
    interface LeafVectorSearch {
        void search(KnnCollector collector, AcceptDocs acceptDocs) throws IOException;
    }

    /**
     * Works out the search of a leaf's parts, once. Only called when {@link #canSplitLeaves()}, for a leaf with posting lists
     * ({@link #postingListsReader}). A query type that can split implements it with {@link #segmentPartSearch(LeafReaderContext,
     * Weight, LeafVectorSearch, LeafVectorSearch)}.
     */
    SegmentPartSearch segmentPartSearch(LeafReaderContext ctx, Weight filterWeight, boolean usePrecondition) throws IOException {
        throw new UnsupportedOperationException();
    }

    /**
     * The search of a leaf's parts, which {@code plan} and {@code search} run with the leaf's accepted docs
     * ({@link #splitLeafAcceptDocs}). A filter is read once, by the plan, and the parts reuse its accepted docs, of which they only
     * read what the plan has already computed. Without a filter, the plan and each part build their own, on their own thread:
     * Lucene's test readers check that live docs are read by the thread that acquired them.
     */
    final SegmentPartSearch segmentPartSearch(LeafReaderContext ctx, Weight filterWeight, LeafVectorSearch plan, LeafVectorSearch search) {
        SetOnce<AcceptDocs> planned = new SetOnce<>(); // the plan's, which the parts reuse if there is a filter
        return new SegmentPartSearch(collector -> {
            AcceptDocs acceptDocs = splitLeafAcceptDocs(ctx, filterWeight);
            if (acceptDocs != null) {
                planned.set(acceptDocs);
                plan.search(collector, acceptDocs);
                // The parts share these and only read them, so their bits and slice range are built here, on one thread. After
                // the plan: built before it, the bits would change its estimate of the filter's size from a lone search's.
                acceptDocs.bits();
            }
        }, collector -> {
            AcceptDocs acceptDocs = filterWeight == null ? splitLeafAcceptDocs(ctx, null) : planned.get();
            if (acceptDocs != null) {
                search.search(collector, acceptDocs);
            }
        });
    }

    /**
     * The docs the search of a split leaf may match: those of {@link #leafAcceptDocs}, unless the query searches a data slice.
     * Null if there are none.
     */
    AcceptDocs splitLeafAcceptDocs(LeafReaderContext ctx, Weight filterWeight) throws IOException {
        return leafAcceptDocs(ctx, filterWeight);
    }

    /**
     * The leaf's reader of the field's DiskBBQ posting lists, or null if the leaf has fewer than two posting lists to split
     * across parts: a field can hold segments of other formats or single-cluster flushes. Reached past the leaf's reader
     * wrappers, which only the plan of a split leaf skips.
     */
    static IVFVectorsReader<?> postingListsReader(LeafReader reader, String field) {
        SegmentReader segmentReader = Lucene.tryUnwrapSegmentReader(reader);
        if (segmentReader == null) {
            return null;
        }
        KnnVectorsReader vectorsReader = segmentReader.getVectorReader();
        if (vectorsReader instanceof PerFieldKnnVectorsFormat.FieldsReader perField) {
            vectorsReader = perField.getFieldReader(field);
        }
        return vectorsReader instanceof IVFVectorsReader<?> ivf && ivf.numPostingLists(field) > 1 ? ivf : null;
    }

    /** How many of a leaf's vectors the query considers: all, unless it searches a data slice. Sizes the leaf's scoring estimate. */
    int searchedVectors(LeafReaderContext ctx, int numVectors) throws IOException {
        return numVectors;
    }

    /** The docs a leaf's search may match: its live docs, within the filter's. Null if the filter matches nothing in the leaf. */
    static AcceptDocs leafAcceptDocs(LeafReaderContext ctx, Weight filterWeight) throws IOException {
        final LeafReader reader = ctx.reader();
        final Bits liveDocs = reader.getLiveDocs();
        final int maxDoc = reader.maxDoc();
        if (filterWeight == null) {
            return liveDocs == null ? new ESAcceptDocs.ESAcceptDocsAll() : new ESAcceptDocs.BitsAcceptDocs(liveDocs, maxDoc);
        }
        ScorerSupplier supplier = filterWeight.scorerSupplier(ctx);
        if (supplier == null) {
            return null;
        }
        // the iterator is pulled once, so it needs no caching
        IOSupplier<DocIdSetIterator> docIdIteratorSupplier = () -> supplier.get(Long.MAX_VALUE).iterator();
        LongSupplier costSupplier = supplier::cost;
        return new ESAcceptDocs.ScorerSupplierAcceptDocs(docIdIteratorSupplier, costSupplier, liveDocs, maxDoc);
    }

    /**
     * Rebuilds this query as a new instance of the same concrete type via {@link IVFKnnQueryFactory}.
     * Everything the source carries - query vector, slice ids, parents filter, visit ratio, config
     * resolver - is copied across; only {@code filter}, {@code k}, {@code numCands} and
     * {@code postFilterDelegate} are taken from the arguments.
     * Final so a subclass cannot inherit a sibling's reconstruction by forgetting to override. It has
     * however to register to {@code IVFKnnQueryFactory.cloneWithParams}
     */
    final AbstractIVFKnnVectorQuery clone(Query filter, int k, int numCands, boolean postFilterDelegate) {
        var query = IVFKnnQueryFactory.cloneWithParams(this, filter, k, numCands, postFilterDelegate);
        assert query.getClass() == getClass()
            : "type mismatch: [cloneWithParams] should have generated a " + getClass() + ", got " + query.getClass();
        return query;
    }

    @Override
    public int postFilterExpectedBaseQueryDocMatches(List<LeafReaderContext> leaves) throws IOException {
        float maxOversample = Float.NaN;
        for (LeafReaderContext context : leaves) {
            FieldInfo fieldInfo = context.reader().getFieldInfos().fieldInfo(field);
            if (fieldInfo != null) {
                float segmentOversample = ivfQueryConfigResolver.resolve(fieldInfo, context.reader()).rescoreOversample();
                maxOversample = Float.isNaN(maxOversample) ? segmentOversample : Math.max(maxOversample, segmentOversample);
            }
        }
        // No leaf carries the field, so there is nothing to resolve and nothing to search either; fall back to
        // what configuration declares rather than silently collapsing the pool to k.
        float oversample = Float.isNaN(maxOversample) ? ivfQueryConfigResolver.declaredRescoreOversample() : maxOversample;
        return IvfSegmentConfig.shardMergeBudget(k, oversample);
    }

    /**
     * {@code excludedDocs} are composed into {@code AcceptDocs} so the codec skips them
     *  during posting-list iteration; {@code seedDocsPerLeaf} are ignored.
     */
    @Override
    public Query createRetryQuery(IndexReader reader, int[] excludedDocs, int[][] seedDocsPerLeaf, int remainingK) {
        assert postFilterDelegate : "createRetryQuery expects a post-filter delegate, not the user's own query";
        Query retryFilter = excludedDocs != null && excludedDocs.length > 0 ? new ExcludeDocsQuery(excludedDocs, reader) : null;
        // numCands scales down with k: for IVF the numCands/k ratio is the codec's visit-ratio signal, so
        // carrying the full numCands into a small retry would make the retry explore harder than round 0.
        return clone(retryFilter, remainingK, PostFilterableKnnQuery.numCandsPreservingRatio(numCands, k, remainingK), true);
    }

    @Override
    public Query createPostFilterDelegate(float filterSelectivity) {
        int scaledK = PostFilterableKnnQuery.computeScaledK(k, filterSelectivity);
        return clone(null, scaledK, PostFilterableKnnQuery.numCandsPreservingRatio(numCands, k, scaledK), true);
    }

    @Override
    public ScoreDoc[] finalizeTopK(IndexSearcher searcher, ScoreDoc[] candidatePool, int finalK) throws IOException {
        if (ivfQueryConfigResolver.isAutoCalibrate() == false || candidatePool.length == 0) {
            // Either an outer RescoreKnnVectorQuery owns final scoring, or the field is not rescored at all.
            return candidatePool;
        }
        Query approxTopN = new KnnScoreDocQuery(candidatePool, searcher.getIndexReader());
        Query rescoreQuery = getAutoRescoreQuery(searcher, approxTopN, finalK, candidatePool.length);
        if (rescoreQuery == null) {
            return candidatePool;
        }
        TopDocs rescored = searcher.search(rescoreQuery, finalK);
        // Exact comparisons performed here are ours to report; PostFilterKnnQuery accumulates totalVectorOps().
        vectorOpsCount += candidatePool.length;
        return rescored.scoreDocs;
    }

    @Override
    public ScoreDoc[][] getPostFilterCandidates() {
        if (leaves == null) {
            return new ScoreDoc[0][];
        }
        if (rawPerLeafResults == null) {
            return new ScoreDoc[leaves.size()][];
        }
        // rewrite() produces exactly one result per leaf, in leaf order, so entry i is leaf i's result
        assert rawPerLeafResults.length == leaves.size()
            : "expected one TopDocs per leaf, got " + rawPerLeafResults.length + " for " + leaves.size() + " leaves";
        ScoreDoc[][] perLeafCandidates = new ScoreDoc[leaves.size()][];
        for (int leafOrd = 0; leafOrd < rawPerLeafResults.length; leafOrd++) {
            ScoreDoc[] scoreDocs = rawPerLeafResults[leafOrd].scoreDocs;
            if (scoreDocs.length > 0) {
                // cloned so the orchestrator can sort in place without mutating our TopDocs
                perLeafCandidates[leafOrd] = scoreDocs.clone();
            }
        }
        return perLeafCandidates;
    }

    @Override
    public long totalVectorOps() {
        return vectorOpsCount;
    }

    @Override
    public int k() {
        return k;
    }

    @Override
    public int numCands() {
        return numCands;
    }

    protected IVFCollectorManager getKnnCollectorManager(
        int k,
        SharedMinCompetitiveScore sharedScore,
        QueryTransformCache queryTransformCache
    ) {
        return new IVFCollectorManager(k, sharedScore, queryTransformCache);
    }

    /** Per-leaf collector size for a segment with the given rescore oversample. */
    int leafCollectorBudget(float segmentOversample) {
        return IvfSegmentConfig.leafCollectorBudget(k, segmentOversample);
    }

    @Override
    public final void profile(QueryProfiler queryProfiler) {
        queryProfiler.addVectorOpsCount(vectorOpsCount);
    }

    static class IVFCollectorManager implements KnnCollectorManager {
        private final int k;
        private final SharedMinCompetitiveScore sharedScore;
        private final QueryTransformCache queryTransformCache;

        /**
         * @param sharedScore minimum competitive score shared across leaves, or {@code null} when there is nothing to share
         * @param queryTransformCache cache of transformations of the query vector shared across leaves, or
         *                              {@link QueryTransformCache#NONE} when there is nothing to share. Only handed to
         *                              the search strategies of leaves that search with the query's own vector, see
         *                              {@link #newSearchStrategy}.
         */
        IVFCollectorManager(int k, @Nullable SharedMinCompetitiveScore sharedScore, QueryTransformCache queryTransformCache) {
            this.k = k;
            this.sharedScore = sharedScore;
            this.queryTransformCache = Objects.requireNonNull(queryTransformCache);
        }

        /**
         * Creates the search strategy for this leaf, wired to the cross-leaf shared score and, if the leaf searches with the
         * query's own vector, the query transform cache. A leaf that searches with another vector, such as one preconditioned
         * for its segment, cannot share the transformations of the query's vector.
         *
         * @param searchesQueryVector whether the leaf searches with the query's own vector
         */
        IVFKnnSearchStrategy newSearchStrategy(float visitRatio, int numCands, int queryK, boolean searchesQueryVector) {
            return newSearchStrategy(visitRatio, numCands, queryK, searchesQueryVector, null);
        }

        /**
         * As {@link #newSearchStrategy(float, int, int, boolean)}, for one part of the leaf's search.
         * @param segmentScan shared by the parts of the leaf's search, or null if the leaf is searched whole
         */
        IVFKnnSearchStrategy newSearchStrategy(
            float visitRatio,
            int numCands,
            int queryK,
            boolean searchesQueryVector,
            @Nullable IVFSegmentScan segmentScan
        ) {
            return new IVFKnnSearchStrategy(
                visitRatio,
                numCands,
                queryK,
                sharedScore,
                searchesQueryVector ? queryTransformCache : QueryTransformCache.NONE,
                segmentScan
            );
        }

        @Override
        public AbstractMaxScoreKnnCollector newCollector(int visitedLimit, KnnSearchStrategy searchStrategy, LeafReaderContext context)
            throws IOException {
            return new MaxScoreTopKnnCollector(k, visitedLimit, searchStrategy);
        }
    }
}
