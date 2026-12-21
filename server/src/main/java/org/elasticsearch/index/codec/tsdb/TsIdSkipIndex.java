/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb;

import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.core.Nullable;

import java.io.IOException;
import java.util.Arrays;

/**
 * In-heap copy of the level 0 intervals of the {@code _tsid} skipper of a segment. Documents are sorted by {@code _tsid} ordinal, so
 * the interval for an ordinal is found with a binary search, without I/O.
 * <p>
 * A {@link DocValuesSkipper} is a forward-only cursor and we seek random ordinals, so reusing one does not help: a new skipper reads
 * the skip index from the segment start. Note that the first lookup on a segment builds the copy (12 bytes per interval), and that it
 * is only built if the maximum ordinals never decrease between intervals; otherwise callers use the skipper directly.
 */
final class TsIdSkipIndex {

    private static final int INITIAL_INTERVAL_SIZE_GUESS = 4096;

    private final int[] minDocIDs;
    private final int[] maxDocIDs;
    private final int[] maxOrds;
    private final long minOrd;
    private final long maxOrd;

    private TsIdSkipIndex(int[] minDocIDs, int[] maxDocIDs, int[] maxOrds, long minOrd, long maxOrd) {
        this.minDocIDs = minDocIDs;
        this.maxDocIDs = maxDocIDs;
        this.maxOrds = maxOrds;
        this.minOrd = minOrd;
        this.maxOrd = maxOrd;
    }

    /** Returns the first interval with a maximum ordinal of at least {@code tsIdOrd}, or {@code -1} if out of range. */
    int intervalFor(long tsIdOrd) {
        if (tsIdOrd < minOrd || tsIdOrd > maxOrd) {
            return -1;
        }
        int lo = 0;
        int hi = maxOrds.length - 1;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (maxOrds[mid] < tsIdOrd) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    int minDocID(int interval) {
        return minDocIDs[interval];
    }

    int maxDocID(int interval) {
        return maxDocIDs[interval];
    }

    /** Returns {@code null} if the intervals do not have the expected layout. */
    @Nullable
    static TsIdSkipIndex build(DocValuesSkipper skipper, int maxDocs) throws IOException {
        if (skipper.maxValue() > Integer.MAX_VALUE || skipper.minValue() < 0) {
            return null;
        }
        int size = 0;
        int[] minDocIDs = new int[Math.max(16, maxDocs / INITIAL_INTERVAL_SIZE_GUESS + 1)];
        int[] maxDocIDs = new int[minDocIDs.length];
        int[] maxOrds = new int[minDocIDs.length];
        skipper.advance(0);
        while (skipper.minDocID(0) != DocIdSetIterator.NO_MORE_DOCS) {
            final long intervalMaxOrd = skipper.maxValue(0);
            if (intervalMaxOrd > Integer.MAX_VALUE || (size > 0 && intervalMaxOrd < maxOrds[size - 1])) {
                return null;
            }
            if (size == minDocIDs.length) {
                minDocIDs = ArrayUtil.grow(minDocIDs, size + 1);
                maxDocIDs = ArrayUtil.grow(maxDocIDs, size + 1);
                maxOrds = ArrayUtil.grow(maxOrds, size + 1);
            }
            minDocIDs[size] = skipper.minDocID(0);
            maxDocIDs[size] = skipper.maxDocID(0);
            maxOrds[size] = (int) intervalMaxOrd;
            size++;
            if (skipper.maxDocID(0) == Integer.MAX_VALUE) {
                break;
            }
            skipper.advance(skipper.maxDocID(0) + 1);
        }
        if (size == 0) {
            return null;
        }
        return new TsIdSkipIndex(
            Arrays.copyOf(minDocIDs, size),
            Arrays.copyOf(maxDocIDs, size),
            Arrays.copyOf(maxOrds, size),
            skipper.minValue(),
            skipper.maxValue()
        );
    }

    /** Builds the index on first use and shares it between the readers of a segment. Building twice concurrently is harmless. */
    static final class Lazy {
        private static final TsIdSkipIndex UNSUPPORTED = new TsIdSkipIndex(new int[0], new int[0], new int[0], 0, -1);

        private final DocValuesProducer docValuesProducer;
        private final FieldInfos fieldInfos;
        private final int maxDocs;
        private volatile TsIdSkipIndex index;

        Lazy(DocValuesProducer docValuesProducer, FieldInfos fieldInfos, int maxDocs) {
            this.docValuesProducer = docValuesProducer;
            this.fieldInfos = fieldInfos;
            this.maxDocs = maxDocs;
        }

        @Nullable
        TsIdSkipIndex get() throws IOException {
            TsIdSkipIndex result = index;
            if (result == null) {
                result = buildIndex();
                index = result;
            }
            return result == UNSUPPORTED ? null : result;
        }

        private TsIdSkipIndex buildIndex() throws IOException {
            final FieldInfo tsIdFieldInfo = fieldInfos.fieldInfo(TSDBSyntheticIdPostingsFormat.TS_ID);
            if (tsIdFieldInfo == null) {
                return UNSUPPORTED;
            }
            final DocValuesSkipper skipper = docValuesProducer.getSkipper(tsIdFieldInfo);
            if (skipper == null) {
                return UNSUPPORTED;
            }
            final TsIdSkipIndex built = build(skipper, maxDocs);
            return built == null ? UNSUPPORTED : built;
        }
    }
}
