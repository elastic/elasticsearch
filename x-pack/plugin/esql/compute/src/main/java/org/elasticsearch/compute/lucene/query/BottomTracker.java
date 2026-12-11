/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldComparator;
import org.apache.lucene.search.FieldComparatorSource;
import org.apache.lucene.search.LeafFieldComparator;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TopFieldCollector;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.core.Nullable;

import java.io.IOException;

/**
 * Remembers the bottom of the queue of a {@link TopFieldCollector}: the least competitive row it keeps once the queue is
 * full. Lucene doesn't expose it, so this wraps the comparator of the first sort key and records the slot the collector
 * passes to {@link LeafFieldComparator#setBottom}. The comparator still does all the work, its skipping included.
 * <p>
 * Collectors of different drivers share the bottom through {@link SharedSortBound}, so a driver can skip a segment that
 * another driver's full queue already beats.
 */
final class BottomTracker extends FieldComparatorSource {
    private final SortField sortField;
    private FieldComparator<?> comparator;
    private int bottomSlot = -1;

    BottomTracker(SortField sortField) {
        this.sortField = sortField;
    }

    /**
     * Whether the bottom of a collector with {@code sort} can be tracked. A collector whose sort is a prefix of the index
     * sort ends each segment early instead, and it only knows to do so while its sort equals the index sort.
     */
    static boolean canTrack(Sort sort, @Nullable Sort indexSort) {
        SortField.Type type = sort.getSort()[0].getType();
        if (type == SortField.Type.SCORE || type == SortField.Type.DOC) {
            return false;
        }
        return indexSort == null || Lucene.canEarlyTerminate(sort, indexSort) == false;
    }

    /**
     * The sort to collect with: {@code sort} with its first key tracked.
     */
    Sort track(Sort sort) {
        SortField[] fields = sort.getSort().clone();
        assert fields[0] == sortField;
        fields[0] = new SortField(sortField.getField(), this, sortField.getReverse());
        return new Sort(fields);
    }

    /**
     * The value of the first sort key of the bottom of the queue, or {@code null} while the queue isn't full.
     */
    @Nullable
    Object bottomValue() {
        return bottomSlot < 0 ? null : comparator.value(bottomSlot);
    }

    @Override
    public FieldComparator<?> newComparator(String fieldname, int numHits, Pruning pruning, boolean reversed) {
        assert comparator == null : "one collector per tracker";
        comparator = sortField.getComparator(numHits, pruning);
        return new Tracking<>(comparator);
    }

    private final class Tracking<T> extends FieldComparator<T> {
        private final FieldComparator<T> in;

        Tracking(FieldComparator<T> in) {
            this.in = in;
        }

        @Override
        public int compare(int slot1, int slot2) {
            return in.compare(slot1, slot2);
        }

        @Override
        public void setTopValue(T value) {
            in.setTopValue(value);
        }

        @Override
        public T value(int slot) {
            return in.value(slot);
        }

        @Override
        public int compareValues(T first, T second) {
            return in.compareValues(first, second);
        }

        @Override
        public void setSingleSort() {
            in.setSingleSort();
        }

        @Override
        public void disableSkipping() {
            in.disableSkipping();
        }

        @Override
        public LeafFieldComparator getLeafComparator(LeafReaderContext context) throws IOException {
            return new TrackingLeaf(in.getLeafComparator(context));
        }
    }

    private final class TrackingLeaf implements LeafFieldComparator {
        private final LeafFieldComparator in;

        TrackingLeaf(LeafFieldComparator in) {
            this.in = in;
        }

        @Override
        public void setBottom(int slot) throws IOException {
            in.setBottom(slot);
            bottomSlot = slot;
        }

        @Override
        public int compareBottom(int doc) throws IOException {
            return in.compareBottom(doc);
        }

        @Override
        public int compareTop(int doc) throws IOException {
            return in.compareTop(doc);
        }

        @Override
        public void copy(int slot, int doc) throws IOException {
            in.copy(slot, doc);
        }

        @Override
        public void setScorer(Scorable scorer) throws IOException {
            in.setScorer(scorer);
        }

        @Override
        public DocIdSetIterator competitiveIterator() throws IOException {
            return in.competitiveIterator();
        }

        @Override
        public void setHitsThresholdReached() throws IOException {
            in.setHitsThresholdReached();
        }
    }
}
