/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querydsl.query;

import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.TsidHash;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Matches the docs of the time series in a sample of whole time series: those whose {@code _tsid} hashes to less than the
 * probability (see {@link TsidHash}). It's the Lucene query of {@code TSID_HASH(_tsid, seed) < probability}, and matches the
 * same docs.
 * <p>
 * Per segment, each distinct {@code _tsid} is hashed once, and docs are matched by the ordinal of their {@code _tsid}.
 * Time-series segments are sorted by {@code _tsid}, so the docs of a time series are adjacent. With a doc values skipper
 * on {@code _tsid} in such a segment, blocks of docs whose time series aren't sampled are skipped without reading their
 * doc values.
 */
public final class TsidSampleQuery extends Query {
    private final double probability;
    private final long seed;

    public TsidSampleQuery(double probability, long seed) {
        this.probability = probability;
        this.seed = seed;
    }

    public double probability() {
        return probability;
    }

    public long seed() {
        return seed;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) {
        return new ConstantScoreWeight(this, boost) {
            /**
             * The sampled ordinals of each segment. Several scorers can be built for one segment: one per slice of it,
             * and again when an ES|QL driver resumes on another thread. Each segment is only hashed once.
             */
            private final Map<LeafReaderContext, SegmentSample> segmentSamples = new ConcurrentHashMap<>();

            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
                LeafReader reader = context.reader();
                SortedDocValues tsids = reader.getSortedDocValues(TimeSeriesIdFieldMapper.NAME);
                if (tsids == null) {
                    return null;
                }
                FixedBitSet sampled = segmentSamples.computeIfAbsent(context, c -> new SegmentSample()).sampledOrds(tsids);
                if (sampled == null) {
                    return null;
                }
                DocValuesSkipper skipper = sortedByTsid(reader) ? reader.getDocValuesSkipper(TimeSeriesIdFieldMapper.NAME) : null;
                DocIdSetIterator approximation = skipper == null ? tsids : new SkippingIterator(tsids, skipper, sampled, reader.maxDoc());
                TwoPhaseIterator iterator = new TwoPhaseIterator(approximation) {
                    @Override
                    public boolean matches() throws IOException {
                        return sampled.get(tsids.ordValue());
                    }

                    @Override
                    public float matchCost() {
                        // Reading the ordinal, and looking it up in the bit set.
                        return 2;
                    }
                };
                return new DefaultScorerSupplier(new ConstantScoreScorer(score(), scoreMode, iterator));
            }

            @Override
            public boolean isCacheable(LeafReaderContext context) {
                // Every query picks a random seed, so the same query is hardly ever run again.
                return false;
            }
        };
    }

    /**
     * Whether the docs of the segment are sorted by {@code _tsid} first, so that the {@code _tsid} ordinals don't decrease
     * with the doc ID, which {@link SkippingIterator} relies on.
     */
    private static boolean sortedByTsid(LeafReader reader) {
        Sort sort = reader.getMetaData().sort();
        if (sort == null || sort.getSort().length == 0) {
            return false;
        }
        SortField first = sort.getSort()[0];
        return first.getField().equals(TimeSeriesIdFieldMapper.NAME) && first.getReverse() == false;
    }

    /**
     * The sampled ordinals of a segment, computed by the first scorer built for the segment, and reused by the others.
     */
    private final class SegmentSample {
        private boolean computed;
        @Nullable
        private FixedBitSet sampled;

        /**
         * Returns the ordinals of the sampled time series in the segment, or {@code null} if there are none. Scorers of
         * the segment built at the same time wait for the first one to hash the {@code _tsid}s.
         */
        @Nullable
        synchronized FixedBitSet sampledOrds(SortedDocValues tsids) throws IOException {
            if (computed == false) {
                sampled = hashOrds(tsids);
                computed = true;
            }
            return sampled;
        }
    }

    /**
     * Hashes the {@code _tsid}s of the segment, and returns the ordinals of the sampled time series, or {@code null} if
     * there are none.
     */
    @Nullable
    private FixedBitSet hashOrds(SortedDocValues tsids) throws IOException {
        int valueCount = tsids.getValueCount();
        if (valueCount == 0) {
            return null;
        }
        FixedBitSet sampled = new FixedBitSet(valueCount);
        TermsEnum terms = tsids.termsEnum();
        MurmurHash3.Hash128 scratch = new MurmurHash3.Hash128();
        for (BytesRef tsid = terms.next(); tsid != null; tsid = terms.next()) {
            if (TsidHash.process(tsid, seed, scratch) < probability) {
                sampled.set((int) terms.ord());
            }
        }
        return sampled.nextSetBit(0) == DocIdSetIterator.NO_MORE_DOCS ? null : sampled;
    }

    /**
     * Iterates over the docs of the {@code _tsid} doc values, except blocks of docs, according to the skipper, that
     * have no sampled ordinal. It's the approximation of a two-phase iterator that checks the ordinal of each doc.
     * <p>
     * The segment is sorted by {@code _tsid}, so the ordinals don't decrease with the doc ID. So the next block with a
     * sampled ordinal is the next block with the smallest sampled ordinal that isn't smaller than the ordinals of the
     * current block, and the skipper finds it by that one ordinal.
     */
    private static final class SkippingIterator extends DocIdSetIterator {
        private final SortedDocValues tsids;
        private final DocValuesSkipper skipper;
        private final FixedBitSet sampled;
        private final int maxDoc;
        private int doc = -1;

        SkippingIterator(SortedDocValues tsids, DocValuesSkipper skipper, FixedBitSet sampled, int maxDoc) {
            this.tsids = tsids;
            this.skipper = skipper;
            this.sampled = sampled;
            this.maxDoc = maxDoc;
        }

        @Override
        public int docID() {
            return doc;
        }

        @Override
        public int nextDoc() throws IOException {
            return advance(doc + 1);
        }

        @Override
        public int advance(int target) throws IOException {
            target = skipUnsampledBlocks(target);
            doc = target == NO_MORE_DOCS ? NO_MORE_DOCS : tsids.advance(target);
            return doc;
        }

        /**
         * Returns the first doc on or after {@code target} that isn't in a block without sampled ordinals.
         */
        private int skipUnsampledBlocks(int target) throws IOException {
            if (target >= maxDoc) {
                return NO_MORE_DOCS;
            }
            if (target > skipper.maxDocID(0)) {
                skipper.advance(target);
                if (skipper.minDocID(0) == NO_MORE_DOCS) {
                    return NO_MORE_DOCS;
                }
            }
            int next = sampled.nextSetBit((int) skipper.minValue(0));
            if (next == NO_MORE_DOCS) {
                return NO_MORE_DOCS;
            }
            skipper.advance(next, next);
            return skipper.minDocID(0) == NO_MORE_DOCS ? NO_MORE_DOCS : Math.max(target, skipper.minDocID(0));
        }

        @Override
        public long cost() {
            return tsids.cost();
        }
    }

    @Override
    public void visit(QueryVisitor visitor) {
        if (visitor.acceptField(TimeSeriesIdFieldMapper.NAME)) {
            visitor.visitLeaf(this);
        }
    }

    @Override
    public String toString(String field) {
        return TimeSeriesIdFieldMapper.NAME + ":sample[probability=" + probability + ", seed=" + seed + "]";
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof TsidSampleQuery that && Double.compare(probability, that.probability) == 0 && seed == that.seed;
    }

    @Override
    public int hashCode() {
        return Objects.hash(classHash(), probability, seed);
    }
}
