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
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.TsidHash;

import java.io.IOException;
import java.util.Objects;

/**
 * Matches the docs of a sample of whole time series: those whose {@code _tsid} hashes below the probability (see
 * {@link TsidHash}). Equivalent to {@code TSID_HASH(_tsid, seed) < probability}.
 * <p>
 * In segments sorted by {@code _tsid} with a doc values skipper, the {@code _tsid}s of a block of docs are hashed when the
 * scorer reaches it, and unsampled blocks are skipped. Otherwise, each doc's {@code _tsid} is hashed when it's checked.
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
            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
                LeafReader reader = context.reader();
                SortedDocValues tsids = reader.getSortedDocValues(TimeSeriesIdFieldMapper.NAME);
                if (tsids == null) {
                    return null;
                }
                return new ScorerSupplier() {
                    @Override
                    public Scorer get(long leadCost) throws IOException {
                        return new ConstantScoreScorer(score(), scoreMode, sampledDocs(reader, tsids, leadCost));
                    }

                    @Override
                    public long cost() {
                        return tsids.cost();
                    }
                };
            }

            @Override
            public boolean isCacheable(LeafReaderContext context) {
                // Each query has a random seed, so it's hardly ever repeated.
                return false;
            }
        };
    }

    /**
     * Returns the sampled docs of the segment.
     */
    private TwoPhaseIterator sampledDocs(LeafReader reader, SortedDocValues tsids, long leadCost) throws IOException {
        DocValuesSkipper skipper = sortedByTsid(reader) ? reader.getDocValuesSkipper(TimeSeriesIdFieldMapper.NAME) : null;
        // Hash per doc if fewer docs will be checked than the segment has time series.
        if (skipper == null || leadCost < tsids.getValueCount()) {
            return hashedPerDoc(tsids);
        } else {
            return hashedPerBlock(tsids, skipper, reader.maxDoc());
        }
    }

    /**
     * Whether the {@code _tsid} ordinals don't decrease with the doc ID, which {@link SkippingIterator} relies on.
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
     * Returns the sampled docs, hashing the {@code _tsid} of each doc that's checked.
     * Remembers the last ordinal, so sorted segments hash each time series once.
     */
    private TwoPhaseIterator hashedPerDoc(SortedDocValues tsids) {
        MurmurHash3.Hash128 scratch = new MurmurHash3.Hash128();
        return new TwoPhaseIterator(tsids) {
            private int lastOrd = -1;
            private boolean lastSampled;

            @Override
            public boolean matches() throws IOException {
                int ord = tsids.ordValue();
                if (ord != lastOrd) {
                    lastSampled = isSampled(tsids.lookupOrd(ord), scratch);
                    lastOrd = ord;
                }
                return lastSampled;
            }

            @Override
            public float matchCost() {
                // For a new ordinal: look up and hash its _tsid.
                // A sparse lookup decompresses a new block of the terms dictionary, about a microsecond.
                return 1000;
            }
        };
    }

    /**
     * Returns the sampled docs, hashing the {@code _tsid}s of a block of docs when reaching it, and skipping unsampled
     * blocks.
     */
    private TwoPhaseIterator hashedPerBlock(SortedDocValues tsids, DocValuesSkipper skipper, int maxDoc) throws IOException {
        SkippingIterator skippingIterator = new SkippingIterator(tsids, skipper, maxDoc);
        return new TwoPhaseIterator(skippingIterator) {
            @Override
            public boolean matches() throws IOException {
                return skippingIterator.sampled.get(tsids.ordValue());
            }

            @Override
            public float matchCost() {
                // Read the ordinal, look up its bit.
                return 2;
            }
        };
    }

    private boolean isSampled(BytesRef tsid, MurmurHash3.Hash128 scratch) {
        return TsidHash.process(tsid, seed, scratch) < probability;
    }

    /**
     * The approximation for sorted segments: iterates over the docs, skipping blocks without sampled time series. Hashes
     * the {@code _tsid}s of a block when entering it. The ordinal ranges of the blocks don't decrease, so each
     * {@code _tsid} is hashed at most once, reading the terms dictionary forward.
     */
    private final class SkippingIterator extends DocIdSetIterator {
        private final SortedDocValues tsids;
        private final DocValuesSkipper skipper;
        private final int maxDoc;
        private final TermsEnum terms;
        private final MurmurHash3.Hash128 scratch = new MurmurHash3.Hash128();
        private int doc = -1;

        /**
         * Whether each ordinal is sampled. Only set for the ordinals of the blocks reached.
         */
        private final FixedBitSet sampled;

        /**
         * The largest hashed ordinal, where {@link #terms} is positioned, or -1 before the first.
         */
        private long hashedUpTo = -1;

        SkippingIterator(SortedDocValues tsids, DocValuesSkipper skipper, int maxDoc) throws IOException {
            this.tsids = tsids;
            this.skipper = skipper;
            this.maxDoc = maxDoc;
            this.terms = tsids.termsEnum();
            this.sampled = new FixedBitSet(tsids.getValueCount());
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
         * Returns the first doc at or after {@code target} in a block with sampled time series.
         */
        private int skipUnsampledBlocks(int target) throws IOException {
            // The current block has sampled time series, or the loop below would have left it
            if (target <= skipper.maxDocID(0)) {
                return target;
            }
            while (target < maxDoc) {
                skipper.advance(target);
                if (skipper.minDocID(0) == NO_MORE_DOCS) {
                    break;
                }
                // The skipper's values are the block's _tsid ordinals
                if (hashBlock((int) skipper.minValue(0), (int) skipper.maxValue(0))) {
                    return Math.max(target, skipper.minDocID(0));
                }
                target = skipper.maxDocID(0) + 1;
            }
            return NO_MORE_DOCS;
        }

        /**
         * Hashes the block's {@code _tsid}s that aren't hashed yet. Returns whether any ordinal of the block is sampled.
         */
        private boolean hashBlock(int minOrd, int maxOrd) throws IOException {
            for (long ord = Math.max(minOrd, hashedUpTo + 1); ord <= maxOrd; ord++) {
                if (ord == hashedUpTo + 1) {
                    terms.next();
                } else {
                    terms.seekExact(ord);
                }
                hashedUpTo = ord;
                if (isSampled(terms.term(), scratch)) {
                    sampled.set((int) ord);
                }
            }
            return sampled.nextSetBit(minOrd, maxOrd + 1) != NO_MORE_DOCS;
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
