/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.ScoreDoc;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.lucene.query.LuceneOperator.LuceneScorer;
import org.elasticsearch.compute.lucene.query.LuceneTopNSourceOperator.PerShardCollector;
import org.elasticsearch.compute.lucene.query.LuceneTopNSourceOperator.PerShardCollectorProvider;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.DateFieldMapper;

import java.io.IOException;

/**
 * Collects with the top N collectors of Lucene, {@code TopFieldCollector} and {@code TopScoreDocCollector}.
 * <p>
 *     When the first sort key is a date field, the collector skips the segments and the doc values skipper blocks that
 *     can't beat the {@link SharedSortBound} of the request, and offers the bottom of its queue to it.
 * </p>
 */
final class LuceneTopNCollector implements TopNCollector {
    // We use the same value as the INITIAL_INTERVAL from CancellableBulkScorer
    private static final int NUM_DOCS_INTERVAL = 1 << 12;

    /**
     * The first sort key that the collectors of a request share a bound on.
     *
     * @param field        the field of the first sort key
     * @param ascending    whether the first key sorts ascending
     * @param missingFirst whether documents without a value sort first
     * @param sortBound    the bound shared by the operators of the request
     */
    record SharedBound(String field, boolean ascending, boolean missingFirst, SharedSortBound sortBound) {}

    private final ShardContext shardContext;
    private final PerShardCollector collector;
    private final int limit;
    private final int sortKeys;
    private final boolean needsScore;
    @Nullable
    private final SharedBound shared;
    /**
     * The resolution of the sort field, or {@code null} if the collector doesn't share the bound. Only date fields share it.
     */
    @Nullable
    private final DateFieldMapper.Resolution boundResolution;
    private final boolean skipShard;

    /**
     * The segment whose point value range is cached in {@link #boundLeafRange}.
     */
    private LeafReaderContext boundLeaf;
    @Nullable
    private long[] boundLeafRange;
    @Nullable
    private BlockSkipper blockSkipper;

    LuceneTopNCollector(
        ShardContext shardContext,
        PerShardCollectorProvider provider,
        int limit,
        int sortKeys,
        boolean needsScore,
        @Nullable SharedBound shared
    ) throws IOException {
        this.shardContext = shardContext;
        this.limit = limit;
        this.sortKeys = sortKeys;
        this.needsScore = needsScore;
        this.shared = shared;
        this.boundResolution = shared == null ? null : resolution(shardContext, shared.field());
        this.collector = provider.newPerShardCollector(shardContext, boundResolution != null);
        this.skipShard = cannotBeatBound();
    }

    @Override
    public ShardContext shardContext() {
        return shardContext;
    }

    @Override
    public void collect(LuceneScorer scorer) throws IOException {
        try {
            Long bound = skipShard || boundResolution == null
                ? null
                : shared.sortBound().bound(shared.field(), shared.ascending(), boundResolution);
            if (skipShard || canSkipPointSegment(scorer.leafReaderContext(), bound)) {
                scorer.markAsDone();
            } else {
                int numDocs = skipBlocks(scorer, bound);
                if (scorer.isDone() == false) {
                    var leafCollector = collector.getLeafCollector(scorer.leafReaderContext());
                    scorer.scoreNextRange(leafCollector, scorer.leafReaderContext().reader().getLiveDocs(), numDocs);
                    offerBottom();
                }
            }
        } catch (CollectionTerminatedException cte) {
            // Lucene terminated early the collection (doing topN for an index that's sorted and the topN uses the same sorting)
            scorer.markAsDone();
        }
        if (scorer.isDone()) {
            blockSkipper = null;
        }
    }

    @Override
    public Hits hits() {
        /*
         * Important note for anyone who looks at this and has bright ideas:
         * There *is* a method in lucene to return topDocs with an offset
         * and a limit. So you'd *think* you can scroll the top docs there.
         * But you can't. It's expressly forbidden to call any of the `topDocs`
         * methods more than once. You *must* call `topDocs` once and use the
         * array.
         */
        ScoreDoc[] topDocs = collector.collector.topDocs().scoreDocs;
        offerBound(topDocs);
        if (topDocs.length == limit) {
            collector.offerLowestScore(topDocs[limit - 1]);
        }
        int[] docs = new int[topDocs.length];
        float[] scores = needsScore ? new float[topDocs.length] : null;
        for (int i = 0; i < topDocs.length; i++) {
            docs[i] = topDocs[i].doc;
            if (scores != null) {
                scores[i] = score(topDocs[i]);
            }
        }
        return new Hits(docs, scores);
    }

    private float score(ScoreDoc scoreDoc) {
        if (scoreDoc instanceof FieldDoc fieldDoc) {
            if (Float.isNaN(fieldDoc.score)) {
                return (Float) fieldDoc.fields[sortKeys + 1];
            } else {
                return fieldDoc.score;
            }
        } else {
            return scoreDoc.score;
        }
    }

    /**
     * Offers the first sort key of the last row of a full top N to the shared bound.
     */
    private void offerBound(ScoreDoc[] topDocs) {
        if (boundResolution == null || topDocs.length < limit || topDocs.length == 0) {
            return;
        }
        // Documents without a value sort with the extreme values, which aren't a bound
        if (topDocs[topDocs.length - 1] instanceof FieldDoc last
            && last.fields[0] instanceof Long value
            && value != Long.MIN_VALUE
            && value != Long.MAX_VALUE) {
            shared.sortBound().offer(shared.field(), shared.ascending(), boundResolution, value);
        }
    }

    /**
     * Offers the first sort key of the bottom of the collector's queue, once it is full, to the shared bound. The rows of
     * the queue only get better, so the bound holds for the top N the operator emits.
     */
    private void offerBottom() {
        // Documents without a value sort with the extreme values, which aren't a bound
        if (collector.bottomValue() instanceof Long value && value != Long.MIN_VALUE && value != Long.MAX_VALUE) {
            shared.sortBound().offer(shared.field(), shared.ascending(), boundResolution, value);
        }
    }

    /**
     * Uses points to prune a whole segment. Segments with a doc values skipper are pruned by {@link #skipBlocks}.
     */
    private boolean canSkipPointSegment(LeafReaderContext leaf, @Nullable Long bound) throws IOException {
        if (bound == null) {
            return false;
        }
        if (boundLeaf != leaf) {
            DateFieldMapper.DateFieldType fieldType = (DateFieldMapper.DateFieldType) shardContext.fieldType(shared.field());
            boundLeaf = leaf;
            boundLeafRange = fieldType.indexType().hasPoints() ? valueRange(fieldType, leaf.reader()) : null;
        }
        return boundLeafRange != null && SharedSortBound.canSkip(shared.ascending(), boundLeafRange[0], boundLeafRange[1], bound);
    }

    /**
     * Whether no value of the sort field in the shard can beat the shared bound.
     */
    private boolean cannotBeatBound() throws IOException {
        if (boundResolution == null) {
            return false;
        }
        DateFieldMapper.DateFieldType fieldType = (DateFieldMapper.DateFieldType) shardContext.fieldType(shared.field());
        long[] range = valueRange(fieldType, shardContext.searcher().getIndexReader());
        return range != null && shared.sortBound().canSkip(shared.field(), shared.ascending(), boundResolution, range[0], range[1]);
    }

    /**
     * The smallest and largest value of the sort field in {@code reader}, or {@code null} if documents without a value
     * could beat a bound or the range is unknown.
     */
    @Nullable
    private long[] valueRange(DateFieldMapper.DateFieldType fieldType, IndexReader reader) throws IOException {
        // An alias resolves to the field that holds the statistics
        String name = fieldType.name();
        long min;
        long max;
        if (fieldType.indexType().hasPoints()) {
            // Documents without a value beat any bound when they sort first
            if (shared.missingFirst() && PointValues.getDocCount(reader, name) != reader.maxDoc()) {
                return null;
            }
            byte[] minPacked = PointValues.getMinPackedValue(reader, name);
            byte[] maxPacked = PointValues.getMaxPackedValue(reader, name);
            // Without points, no document has a value
            min = minPacked == null ? Long.MAX_VALUE : LongPoint.decodeDimension(minPacked, 0);
            max = maxPacked == null ? Long.MIN_VALUE : LongPoint.decodeDimension(maxPacked, 0);
        } else if (fieldType.indexType().hasDocValuesSkipper()) {
            if (shared.missingFirst() && DocValuesSkipper.globalDocCount(reader, name) != reader.maxDoc()) {
                return null;
            }
            // Unknown bounds come back as the widest range
            min = DocValuesSkipper.globalMinValue(reader, name);
            max = DocValuesSkipper.globalMaxValue(reader, name);
        } else {
            return null;
        }
        return new long[] { min, max };
    }

    @Nullable
    private static DateFieldMapper.Resolution resolution(ShardContext shardContext, String field) {
        return shardContext.fieldType(field) instanceof DateFieldMapper.DateFieldType date ? date.resolution() : null;
    }

    private int skipBlocks(LuceneScorer scorer, @Nullable Long bound) throws IOException {
        if (bound == null) {
            return NUM_DOCS_INTERVAL;
        }
        if (blockSkipper == null || blockSkipper.matches(scorer) == false) {
            String field = scorer.shardContext().fieldType(shared.field()).name();
            if (shared.missingFirst() == false && scorer.leafReaderContext().reader().getFieldInfos().fieldInfo(field) == null) {
                // All documents in the segment sort behind the bound.
                scorer.markAsDone();
                return 0;
            }
            blockSkipper = new BlockSkipper(scorer, field, shared.missingFirst());
        }
        boolean ascending = shared.ascending();
        return blockSkipper.skip(ascending ? Long.MIN_VALUE : bound, ascending ? bound : Long.MAX_VALUE, NUM_DOCS_INTERVAL);
    }

    private static final class BlockSkipper {
        private final LuceneScorer scorer;
        private final Thread thread = Thread.currentThread();
        @Nullable
        private final DocValuesSkipper skipper;

        BlockSkipper(LuceneScorer scorer, String field, boolean missingFirst) throws IOException {
            this.scorer = scorer;
            LeafReader reader = scorer.leafReaderContext().reader();
            var newSkipper = reader.getDocValuesSkipper(field);
            if (newSkipper == null || missingFirst && newSkipper.docCount() != reader.maxDoc()) {
                this.skipper = null;
            } else {
                this.skipper = newSkipper;
            }
        }

        boolean matches(LuceneScorer scorer) {
            return this.scorer == scorer && thread == Thread.currentThread();
        }

        /**
         * Advances the scorer to the next block that may contain a value in the inclusive range.
         * Returns the number of documents to score, capped at {@code numDocs}, or zero if no block remains.
         * If block skipping is unavailable, returns {@code numDocs}.
         */
        int skip(long minValue, long maxValue, int numDocs) throws IOException {
            if (skipper == null) {
                return numDocs;
            }
            if (skipper.minValue() > maxValue || skipper.maxValue() < minValue) {
                scorer.markAsDone();
                return 0;
            }
            if (scorer.position() > skipper.maxDocID(0)) {
                skipper.advance(scorer.position());
            }
            skipper.advance(minValue, maxValue);
            int firstDoc = skipper.minDocID(0);
            if (firstDoc == DocIdSetIterator.NO_MORE_DOCS) {
                scorer.markAsDone();
                return 0;
            }
            scorer.skipTo(firstDoc);
            return Math.min(numDocs, skipper.maxDocID(0) - scorer.position() + 1);
        }
    }
}
