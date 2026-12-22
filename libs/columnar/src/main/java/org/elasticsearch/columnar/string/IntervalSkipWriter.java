/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefArray;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.BytesRefIterator;
import org.apache.lucene.util.Counter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Collects the intervals of {@link IntervalSkip} while {@link BloomSkipWriter} takes the slots, and writes them when they
 * serve the column better than its filters do. An entry is cut into at least {@link #INTERVALS_PER_ENTRY} intervals at
 * the widest gaps between its sorted values, and into more where values stand out from their run. It cuts the entries
 * two ways, a lean one and a robust one, and keeps the leanest that rules out well enough. The values of an entry are
 * sorted and measured once for both. The writer fills a partition of entries at a time and keeps the others encoded. It
 * gives up a way of cutting that holds more than {@link #MAX_HELD_BYTES}, whose region is already more than twice the
 * filters, or whose intervals already overlap too much.
 */
final class IntervalSkipWriter {

    /** A gap of {@code typical - LEAN_MARGIN} shared bytes or fewer cuts an entry: only values far from their run get an interval. */
    static final int LEAN_MARGIN = 2;

    /** As {@link #LEAN_MARGIN}, cutting at more gaps, so an entry holding a few values from elsewhere keeps its run's interval short. */
    static final int ROBUST_MARGIN = 1;

    /** The intervals an entry is cut into at least, where no value stands out. */
    static final int INTERVALS_PER_ENTRY = 4;

    /** The most an entry is cut into, where values from elsewhere stand out. */
    static final int MAX_INTERVALS_PER_ENTRY = 32;

    /** The entries of a partition, which the writer sorts and encodes when it is full. */
    static final int PARTITION_ENTRIES = 1 << 15;

    /** The intervals of a partition, for entries cut into many. */
    static final int PARTITION_INTERVALS = 1 << 17;

    /** The heap a way of cutting may hold before the writer gives it up. */
    static final long MAX_HELD_BYTES = 128L << 20;

    /** The values of the column the writer keeps to measure how well the intervals rule out. */
    static final int SAMPLES = 512;

    /** The most entries that hold a value, besides the one that does, that a value of the column may fall in on average. */
    static final double MAX_EXTRA_ENTRIES = 2.0;

    /** As {@link #MAX_EXTRA_ENTRIES}, where a small filter for each entry rules out most of the extra ones. */
    static final double MAX_FILTERED_EXTRA_ENTRIES = 128;

    /** The share of the entries the intervals must rule out for a small filter for each to be worth keeping with them. */
    static final double MIN_RULED_OUT_WITH_FILTERS = 0.75;

    private static final int[] MARGINS = { LEAN_MARGIN, ROBUST_MARGIN };
    private static final int SHARED_BUCKETS = 256;

    private final BytesRefBuilder last = new BytesRefBuilder();
    private final BytesRefBuilder previous = new BytesRefBuilder();
    private final BytesRefBuilder base = new BytesRefBuilder();
    private final BytesRefArray pending = new BytesRefArray(Counter.newCounter());
    private final BytesRefArray sorted = new BytesRefArray(Counter.newCounter());
    private final BytesRefBuilder low = new BytesRefBuilder();
    private final BytesRefBuilder high = new BytesRefBuilder();
    private final int[] histogram = new int[SHARED_BUCKETS];
    private final int[] topGaps = new int[MAX_INTERVALS_PER_ENTRY - 1];
    private final long[] topScores = new long[MAX_INTERVALS_PER_ENTRY - 1];
    private final IntervalSet[] sets = new IntervalSet[MARGINS.length];
    private long[] scores = new long[64];
    private final int[] cutAt = new int[MAX_INTERVALS_PER_ENTRY - 1];
    private final List<BytesRef> samples = new ArrayList<>();
    private int sampleStride = 1;
    private int entryCount;
    private boolean hasBase;
    private boolean ascending = true;
    private boolean descending = true;
    private boolean disabled;

    IntervalSkipWriter() {
        this(PARTITION_ENTRIES);
    }

    /** A writer whose partitions hold {@code partitionEntries} entries, which a test sets small to get several. */
    IntervalSkipWriter(int partitionEntries) {
        for (int i = 0; i < sets.length; i++) {
            sets[i] = new IntervalSet(base, partitionEntries);
        }
    }

    /** Takes the value the next {@link #addLast} adds to the entry. */
    void setLast(BytesRef value) {
        last.copyBytes(value);
        if (hasBase == false) {
            base.copyBytes(value);
            hasBase = true;
        }
    }

    void addLast() {
        if (disabled) {
            return;
        }
        final BytesRef value = last.get();
        if (pending.size() > 0) {
            final int order = value.compareTo(previous.get());
            if (order < 0) {
                ascending = false;
            } else if (order > 0) {
                descending = false;
            }
        }
        pending.append(value);
        previous.copyBytes(value);
    }

    /**
     * Closes the entry that starts at {@code slot}, held by {@code doc}, and cuts its values into intervals. A way of cutting
     * whose region is already more than twice {@code filterBytes}, what the filters of the column take so far, is given up.
     */
    void endEntry(long slot, int doc, long filterBytes) throws IOException {
        if (disabled) {
            return;
        }
        sample();
        final int[] entry = new int[sets.length];
        for (int i = 0; i < sets.length; i++) {
            entry[i] = sets[i].beginEntry(slot, doc);
        }
        cut(entry);
        pending.clear();
        ascending = true;
        descending = true;
        disabled = true;
        for (IntervalSet set : sets) {
            if (set.endEntry() && set.disabled() == false) {
                if (set.encodedBytes() > 2 * filterBytes || set.extras(samples) > 2 * MAX_FILTERED_EXTRA_ENTRIES) {
                    set.disable();
                }
            }
            disabled &= set.disabled();
        }
    }

    /** Keeps the first value of every {@code sampleStride}th entry, thinning the samples to half when there are too many. */
    private void sample() {
        if (pending.size() > 0 && entryCount % sampleStride == 0) {
            samples.add(BytesRef.deepCopyOf(pending.get(low, 0)));
            if (samples.size() > 2 * SAMPLES) {
                for (int i = 0; i < samples.size(); i += 2) {
                    samples.set(i / 2, samples.get(i));
                }
                samples.subList((samples.size() + 1) / 2, samples.size()).clear();
                sampleStride *= 2;
            }
        }
        entryCount++;
    }

    private void cut(int[] entry) {
        sortDistinct();
        final int count = sorted.size();
        if (count == 0) {
            return;
        }
        final int gaps = count - 1;
        int[] cuts = new int[sets.length];
        int most = 0;
        if (gaps > 0) {
            measure(gaps);
            for (int i = 0; i < sets.length; i++) {
                cuts[i] = cutsFor(MARGINS[i], gaps);
                most = Math.max(most, cuts[i]);
            }
            select(gaps, most);
        }
        for (int i = 0; i < sets.length; i++) {
            if (sets[i].disabled()) {
                continue;
            }
            final int taken = cuts[i];
            System.arraycopy(topGaps, 0, cutAt, 0, taken);
            Arrays.sort(cutAt, 0, taken);
            int start = 0;
            for (int k = 0; k < taken; k++) {
                sets[i].addInterval(entry[i], sorted.get(low, start), sorted.get(high, cutAt[k]));
                start = cutAt[k] + 1;
            }
            sets[i].addInterval(entry[i], sorted.get(low, start), sorted.get(high, count - 1));
        }
    }

    /** Fills {@link #sorted} with the distinct values of the entry in order; values that arrive in order are not sorted. */
    private void sortDistinct() {
        sorted.clear();
        final int size = pending.size();
        try {
            if (ascending || descending) {
                for (int i = 0; i < size; i++) {
                    final BytesRef value = pending.get(low, ascending ? i : size - 1 - i);
                    if (sorted.size() == 0 || value.equals(sorted.get(high, sorted.size() - 1)) == false) {
                        sorted.append(value);
                    }
                }
                return;
            }
            final BytesRefIterator values = pending.iterator(BytesRef::compareTo);
            for (BytesRef value = values.next(); value != null; value = values.next()) {
                if (sorted.size() == 0 || value.equals(sorted.get(high, sorted.size() - 1)) == false) {
                    sorted.append(value);
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("values held in memory cannot fail to read", e);
        }
    }

    /** Scores the gaps between the sorted values and counts how many bytes each shares. */
    private void measure(int gaps) {
        if (scores.length < gaps) {
            scores = new long[Math.max(gaps, scores.length * 2)];
        }
        Arrays.fill(histogram, 0);
        BytesRefBuilder lowerSpare = low;
        BytesRefBuilder upperSpare = high;
        BytesRef lower = sorted.get(lowerSpare, 0);
        for (int i = 0; i < gaps; i++) {
            final BytesRef upper = sorted.get(upperSpare, i + 1);
            scores[i] = gap(lower, upper);
            histogram[Math.min(sharedOf(scores[i]), SHARED_BUCKETS - 1)]++;
            // The next pair starts at the value just read, which the spare it sits in keeps until the one after.
            lower = upper;
            final BytesRefBuilder swap = lowerSpare;
            lowerSpare = upperSpare;
            upperSpare = swap;
        }
    }

    /**
     * How many cuts an entry takes. The values of a run share most of their bytes with the next one. A gap that shares
     * clearly less is a value from elsewhere, which an interval of its own keeps from stretching the run's interval over
     * the ids between.
     */
    private int cutsFor(int margin, int gaps) {
        // The median of the bytes shared, counting from the most.
        int seen = 0;
        int typical = 0;
        for (int shared = SHARED_BUCKETS - 1; shared >= 0; shared--) {
            seen += histogram[shared];
            if (seen > gaps / 2) {
                typical = shared;
                break;
            }
        }
        int wide = 0;
        for (int shared = 0; shared < typical - margin; shared++) {
            wide += histogram[shared];
        }
        return Math.min(gaps, Math.min(MAX_INTERVALS_PER_ENTRY - 1, Math.max(INTERVALS_PER_ENTRY - 1, wide)));
    }

    /** Keeps in {@link #topGaps} the {@code k} widest gaps, the widest first and the earlier one where two are as wide. */
    private void select(int gaps, int k) {
        int kept = 0;
        for (int i = 0; i < gaps; i++) {
            final long score = scores[i];
            if (kept == k && score <= topScores[k - 1]) {
                continue;
            }
            int at = Math.min(kept, k - 1);
            while (at > 0 && topScores[at - 1] < score) {
                topScores[at] = topScores[at - 1];
                topGaps[at] = topGaps[at - 1];
                at--;
            }
            topScores[at] = score;
            topGaps[at] = i;
            if (kept < k) {
                kept++;
            }
        }
    }

    /**
     * A stand-in for the distance between two values in order: a shorter shared prefix is a wider gap, then the difference
     * of the bytes that follow it.
     */
    private static long gap(BytesRef lower, BytesRef upper) {
        final int common = Arrays.mismatch(
            lower.bytes,
            lower.offset,
            lower.offset + lower.length,
            upper.bytes,
            upper.offset,
            upper.offset + upper.length
        );
        final int shared = common < 0 ? lower.length : common;
        final int step = byteAt(upper, shared) - byteAt(lower, shared);
        final int next = byteAt(upper, shared + 1) - byteAt(lower, shared + 1);
        return ((long) (Integer.MAX_VALUE - shared) << 17) | (step * 512L + next + 255);
    }

    private static int sharedOf(long score) {
        return (int) (Integer.MAX_VALUE - (score >>> 17));
    }

    private static int byteAt(BytesRef value, int index) {
        return index < value.length ? value.bytes[value.offset + index] & 0xff : 0;
    }

    /**
     * Writes the leanest intervals that rule out well and take fewer bytes than {@code filterBytes}, the filters of the
     * column, and returns where they are; null where none do, and nothing was written.
     */
    StringColumnMetadata.Plain.Skipper finishIfWorthwhile(long filterBytes, IndexOutput skipIndex) throws IOException {
        for (IntervalSet set : sets) {
            if (set.worthwhile(filterBytes, 0, MAX_EXTRA_ENTRIES, samples)) {
                return set.finish(skipIndex, IntervalSkip.Filters.NONE);
            }
        }
        return null;
    }

    /** Whether some way of cutting still holds intervals, so the filters that go with them are worth building. */
    boolean active() {
        return disabled == false;
    }

    /**
     * As {@link #finishIfWorthwhile}, for intervals that rule out too little alone but well enough with a small filter for each
     * entry, which take {@code filterBytesAlongside} bytes and which {@code filters} appends after the intervals; null where
     * none do.
     */
    StringColumnMetadata.Plain.Skipper finishIfWorthwhileWithFilters(
        long filterBytes,
        long filterBytesAlongside,
        IndexOutput skipIndex,
        IntervalSkip.Filters filters
    ) throws IOException {
        final double maxExtras = Math.min(MAX_FILTERED_EXTRA_ENTRIES, entryCount * (1 - MIN_RULED_OUT_WITH_FILTERS));
        for (IntervalSet set : sets) {
            if (set.worthwhile(filterBytes, filterBytesAlongside, maxExtras, samples)) {
                return set.finish(skipIndex, filters);
            }
        }
        return null;
    }
}
