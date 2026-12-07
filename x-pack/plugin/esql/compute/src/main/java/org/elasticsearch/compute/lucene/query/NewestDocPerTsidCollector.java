/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;

import java.io.IOException;

/**
 * A {@link LeafCollector} that forwards only the newest matching document of each time series to its delegate.
 * <p>
 * Time-series indices are sorted by {@code _tsid} ascending and then by {@code @timestamp} descending. Within a segment the
 * documents of a time series are therefore contiguous, and the first one the query matches is the newest. When that document is
 * all a query needs from a series, as for {@code LAST_OVER_TIME}, the rest of the series can be dropped instead of being loaded
 * and aggregated. The caller must make sure nothing downstream drops documents the query matched: otherwise the newest matching
 * document might be dropped while the older ones it replaces were never collected.
 * <p>
 * The {@code _tsid} ordinal of every matching document is compared to the last collected one, which is correct on its own. If
 * {@code _tsid} has a {@link DocValuesSkipper}, {@link #competitiveIterator()} also tells the bulk scorer to jump over skipper
 * blocks that hold nothing but the last collected series, so long series cost a few jumps instead of a visit per document.
 * <p>
 * Segments that aren't sorted that way are passed through to the delegate unchanged.
 */
final class NewestDocPerTsidCollector implements LeafCollector {
    private final LeafCollector delegate;

    private Object scorer;
    private LeafReaderContext leaf;
    private Thread thread;

    /** The {@code _tsid} doc values of the current leaf, or {@code null} to collect every document. */
    @Nullable
    private SortedDocValues tsids;
    /** Jumps over the rest of the last collected series; {@code null} if {@code _tsid} has no skipper. */
    @Nullable
    private SkipSeriesIterator skipSeries;
    private int lastOrd;

    NewestDocPerTsidCollector(LeafCollector delegate) {
        this.delegate = delegate;
    }

    /**
     * Prepares to collect a range of {@code leaf} for {@code scorer}. Doc values iterators only move forward, and must stay on the
     * thread that created them, so they are recreated whenever the scorer, the leaf, or the thread changes. Calls for the same
     * scorer, leaf, and thread keep the state, because they continue where the previous range ended.
     */
    void setLeaf(Object scorer, LeafReaderContext leaf) throws IOException {
        Thread currentThread = Thread.currentThread();
        if (scorer == this.scorer && leaf == this.leaf && currentThread == thread) {
            return;
        }
        assert delegate.competitiveIterator() == null : "the delegate's competitive iterator would be ignored";
        this.scorer = scorer;
        this.leaf = leaf;
        this.thread = currentThread;
        this.lastOrd = -1;
        LeafReader reader = leaf.reader();
        if (isSortedNewestFirstPerTsid(reader.getMetaData().sort())) {
            tsids = reader.getSortedDocValues(TimeSeriesIdFieldMapper.NAME);
        } else {
            tsids = null;
        }
        DocValuesSkipper skipper = tsids == null ? null : reader.getDocValuesSkipper(TimeSeriesIdFieldMapper.NAME);
        skipSeries = skipper == null ? null : new SkipSeriesIterator(skipper, reader.maxDoc());
    }

    /**
     * Whether a segment with this index sort keeps each time series contiguous with its newest document first.
     */
    static boolean isSortedNewestFirstPerTsid(@Nullable Sort sort) {
        if (sort == null) {
            return false;
        }
        SortField[] fields = sort.getSort();
        return fields.length >= 2
            && TimeSeriesIdFieldMapper.NAME.equals(fields[0].getField())
            && fields[0].getReverse() == false
            && DataStreamTimestampFieldMapper.DEFAULT_PATH.equals(fields[1].getField())
            && fields[1].getReverse();
    }

    @Override
    public void setScorer(Scorable scorer) throws IOException {
        delegate.setScorer(scorer);
    }

    @Override
    public void collect(int doc) throws IOException {
        if (tsids != null && tsids.advanceExact(doc)) {
            int ord = tsids.ordValue();
            if (ord == lastOrd) {
                return;
            }
            lastOrd = ord;
        }
        delegate.collect(doc);
    }

    @Override
    public void collectRange(int min, int max) throws IOException {
        for (int doc = min; doc < max;) {
            collect(doc);
            doc = skipSeries == null ? doc + 1 : skipSeries.nextCandidate(doc + 1);
        }
    }

    @Override
    public void collect(DocIdStream stream) throws IOException {
        stream.forEach(this::collect);
    }

    @Override
    public DocIdSetIterator competitiveIterator() {
        return skipSeries;
    }

    /**
     * Matches every document except those that the {@code _tsid} skipper proves belong to the last collected series.
     * <p>
     * The bulk scorer only advances this iterator to documents after the last collected one. Since ordinals never decrease in doc
     * order, a skipper block containing such a target whose maximum ordinal is the last collected ordinal holds nothing but that
     * series from the target to the block's end. The highest such level gives the longest jump.
     */
    private final class SkipSeriesIterator extends DocIdSetIterator {
        private final DocValuesSkipper skipper;
        private final int maxDoc;
        private int doc = -1;

        SkipSeriesIterator(DocValuesSkipper skipper, int maxDoc) {
            this.skipper = skipper;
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
            return doc = nextCandidate(target);
        }

        /**
         * The first document on or after {@code target} that may start a new series.
         */
        int nextCandidate(int target) throws IOException {
            if (lastOrd < 0) {
                return target;
            }
            while (target < maxDoc) {
                // The skipper must only be advanced past its current block.
                if (target > skipper.maxDocID(0)) {
                    skipper.advance(target);
                }
                if (skipper.minDocID(0) > target) {
                    return target;
                }
                int lastDocOfSeries = -1;
                for (int level = 0; level < skipper.numLevels() && skipper.maxValue(level) == lastOrd; level++) {
                    lastDocOfSeries = skipper.maxDocID(level);
                }
                if (lastDocOfSeries < target) {
                    return target;
                }
                target = lastDocOfSeries + 1;
            }
            return NO_MORE_DOCS;
        }

        @Override
        public long cost() {
            return maxDoc;
        }
    }
}
