/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.elasticsearch.common.Rounding;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;

import java.io.IOException;

/**
 * A {@link LeafCollector} that forwards only the newest matching document of each time series, or of each time bucket of each time
 * series, to its delegate.
 * <p>
 * Time-series indices are sorted by {@code _tsid} ascending and then by {@code @timestamp} descending. Within a segment the
 * documents of a time series are therefore contiguous, and the first one the query matches is the newest. The same holds for each
 * time bucket within a series: its documents are contiguous too, newest first. When that document is all a query needs from a
 * series or bucket, as for {@code LAST_OVER_TIME}, the rest can be dropped instead of being loaded and aggregated. The caller must
 * make sure nothing downstream drops documents the query matched: otherwise the newest matching document might be dropped while
 * the older ones it replaces were never collected.
 * <p>
 * The {@code _tsid} ordinal, and with time buckets the {@code @timestamp}, of every matching document is compared to the last
 * collected one, which is correct on its own. If the fields have a {@link DocValuesSkipper}, {@link #competitiveIterator()} also
 * tells the bulk scorer to jump over skipper blocks that hold nothing but the last collected series or bucket, so long series and
 * buckets cost a few jumps instead of a visit per document.
 * <p>
 * Segments that aren't sorted that way are passed through to the delegate unchanged.
 */
final class NewestDocPerTsidCollector implements LeafCollector {
    private final LeafCollector delegate;
    /** Rounds timestamps down to the start of their bucket; {@code null} to collect the newest document of each series. */
    @Nullable
    private final Rounding.Prepared timeBucket;

    private Object scorer;
    private LeafReaderContext leaf;
    private Thread thread;

    /** The {@code _tsid} doc values of the current leaf, or {@code null} to collect every document. */
    @Nullable
    private SortedDocValues tsids;
    /** The {@code @timestamp} doc values of the current leaf; {@code null} without time buckets. */
    @Nullable
    private SortedNumericDocValues timestamps;
    /** Jumps over the rest of the last collected series or bucket; {@code null} if the skippers it needs are missing. */
    @Nullable
    private SkipCollectedIterator skipCollected;
    private int lastOrd;
    /**
     * The start of the bucket of the last collected document. Later documents of the same series at or after it are in the same
     * bucket, because timestamps decrease within a series.
     */
    private long lastBucketStart;

    NewestDocPerTsidCollector(LeafCollector delegate) {
        this(delegate, null);
    }

    /**
     * @param timeBucket rounds timestamps down to the start of their bucket, to collect the newest document of each bucket of each
     *                   series; {@code null} to collect the newest document of each series. It must never round up.
     */
    NewestDocPerTsidCollector(LeafCollector delegate, @Nullable Rounding.Prepared timeBucket) {
        this.delegate = delegate;
        this.timeBucket = timeBucket;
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
        this.lastBucketStart = Long.MAX_VALUE;
        LeafReader reader = leaf.reader();
        tsids = null;
        timestamps = null;
        skipCollected = null;
        if (isSortedNewestFirstPerTsid(reader.getMetaData().sort()) == false) {
            return;
        }
        tsids = reader.getSortedDocValues(TimeSeriesIdFieldMapper.NAME);
        if (tsids == null) {
            return;
        }
        DocValuesSkipper tsidSkipper = reader.getDocValuesSkipper(TimeSeriesIdFieldMapper.NAME);
        if (timeBucket == null) {
            skipCollected = tsidSkipper == null ? null : new SkipCollectedIterator(tsidSkipper, null, reader.maxDoc());
            return;
        }
        timestamps = DocValues.getSortedNumeric(reader, DataStreamTimestampFieldMapper.DEFAULT_PATH);
        DocValuesSkipper timestampSkipper = reader.getDocValuesSkipper(DataStreamTimestampFieldMapper.DEFAULT_PATH);
        // Skipping by series alone would skip the older buckets of the series, so both skippers are needed
        if (tsidSkipper != null && timestampSkipper != null) {
            skipCollected = new SkipCollectedIterator(tsidSkipper, timestampSkipper, reader.maxDoc());
        }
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
            if (timeBucket == null) {
                if (ord == lastOrd) {
                    return;
                }
                lastOrd = ord;
            } else if (timestamps.advanceExact(doc)) {
                long timestamp = timestamps.nextValue();
                if (ord == lastOrd && timestamp >= lastBucketStart) {
                    return;
                }
                lastOrd = ord;
                lastBucketStart = timeBucket.round(timestamp);
            } else {
                // Can't tell the bucket without a timestamp, so collect it and the next document of the series
                lastOrd = ord;
                lastBucketStart = Long.MAX_VALUE;
            }
        }
        delegate.collect(doc);
    }

    @Override
    public void collectRange(int min, int max) throws IOException {
        for (int doc = min; doc < max;) {
            collect(doc);
            doc = skipCollected == null ? doc + 1 : skipCollected.nextCandidate(doc + 1);
        }
    }

    @Override
    public void collect(DocIdStream stream) throws IOException {
        stream.forEach(this::collect);
    }

    @Override
    public DocIdSetIterator competitiveIterator() {
        return skipCollected;
    }

    /**
     * Matches every document except those that the skippers prove belong to the last collected series or bucket.
     * <p>
     * The bulk scorer only advances this iterator to documents after the last collected one. Since ordinals never decrease in doc
     * order, a {@code _tsid} skipper block containing such a target whose maximum ordinal is the last collected ordinal holds
     * nothing but that series from the target to the block's end. With time buckets, a {@code @timestamp} skipper block whose
     * documents all have a timestamp at or after the start of the last collected bucket must end where the series or the bucket
     * does, whichever comes first. The highest such level gives the longest jump.
     */
    private final class SkipCollectedIterator extends DocIdSetIterator {
        private final DocValuesSkipper tsidSkipper;
        @Nullable
        private final DocValuesSkipper timestampSkipper;
        private final int maxDoc;
        private int doc = -1;

        SkipCollectedIterator(DocValuesSkipper tsidSkipper, @Nullable DocValuesSkipper timestampSkipper, int maxDoc) {
            this.tsidSkipper = tsidSkipper;
            this.timestampSkipper = timestampSkipper;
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
         * The first document on or after {@code target} that may start a new series or bucket.
         */
        int nextCandidate(int target) throws IOException {
            if (lastOrd < 0) {
                return target;
            }
            while (target < maxDoc) {
                int lastCollectedDoc = lastDocOfLastSeries(target);
                if (timestampSkipper != null && lastCollectedDoc >= target) {
                    lastCollectedDoc = Math.min(lastCollectedDoc, lastDocOfLastBucket(target));
                }
                if (lastCollectedDoc < target) {
                    return target;
                }
                target = lastCollectedDoc + 1;
            }
            return NO_MORE_DOCS;
        }

        /**
         * The last document of the skipper blocks around {@code target} that only hold the last collected series, or {@code -1}.
         */
        private int lastDocOfLastSeries(int target) throws IOException {
            if (advanceTo(tsidSkipper, target) == false) {
                return -1;
            }
            int lastDoc = -1;
            for (int level = 0; level < tsidSkipper.numLevels() && tsidSkipper.maxValue(level) == lastOrd; level++) {
                lastDoc = tsidSkipper.maxDocID(level);
            }
            return lastDoc;
        }

        /**
         * The last document of the skipper blocks around {@code target} whose documents all have a timestamp at or after the start
         * of the last collected bucket, or {@code -1}.
         */
        private int lastDocOfLastBucket(int target) throws IOException {
            if (advanceTo(timestampSkipper, target) == false) {
                return -1;
            }
            int lastDoc = -1;
            for (int level = 0; level < timestampSkipper.numLevels(); level++) {
                int minDoc = timestampSkipper.minDocID(level);
                int maxDoc = timestampSkipper.maxDocID(level);
                // A document without a timestamp isn't covered by the block's minimum, so the block must have none
                if (timestampSkipper.minValue(level) < lastBucketStart || timestampSkipper.docCount(level) != maxDoc - minDoc + 1) {
                    break;
                }
                lastDoc = maxDoc;
            }
            return lastDoc;
        }

        /**
         * Positions {@code skipper} on the blocks containing {@code target}; {@code false} if no block contains it.
         */
        private static boolean advanceTo(DocValuesSkipper skipper, int target) throws IOException {
            // The skipper must only be advanced past its current block.
            if (target > skipper.maxDocID(0)) {
                skipper.advance(target);
            }
            return skipper.minDocID(0) <= target;
        }

        @Override
        public long cost() {
            return maxDoc;
        }
    }
}
