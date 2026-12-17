/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.numeric;

import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.DataOutput;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.elasticsearch.columnar.substrate.BlockWindows;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * The default skip codec: documents are grouped into intervals, and for each interval the value bounds
 * and doc-id range are recorded. Intervals are aggregated into a small tree so a range query can skip
 * whole subtrees whose bounds miss the query.
 *
 * <p>On a column written in document order, an interval is one slice of {@link #INTERVAL_SIZE} doc ids of a
 * {@link BlockWindows block window}, or a run of whole windows, so a window is either split in slices or wholly in
 * one interval. On any other column an interval holds {@link #INTERVAL_SIZE} documents, extended while it stays a
 * dense run of one constant value. Level-0 entries are a fixed 29 bytes, which is what lets
 * {@link NumericColumnSkipper} jump a level in a constant number of bytes.
 */
public final class MultiLevelSkipIndexCodec implements SkipIndexCodec {

    /** Documents per skip interval (before the constant-run extension), and doc ids per slice of a window. */
    public static final int INTERVAL_SIZE = 4096;
    /** Number of levels in the skip tree. */
    public static final int MAX_LEVEL = 4;
    /** Intervals grouped per level, as a bit shift. */
    public static final int LEVEL_SHIFT = 3;

    private static final int MAX_ACCUMULATORS = 1 << (LEVEL_SHIFT * (MAX_LEVEL - 1));

    @Override
    public byte id() {
        return MULTI_LEVEL_ID;
    }

    @Override
    public Writer writer(BlockWindows windows) {
        return windows.docOrdered() ? new WindowWriter(windows) : new CountWriter();
    }

    @Override
    public DocValuesSkipper reader(NumericColumnMetadata.Skipper meta, IndexInput data) throws IOException {
        return new NumericColumnSkipper(meta, data);
    }

    /** Buffers the encoded levels of the intervals it is given, and the column's totals, until {@link #finish}. */
    private abstract static class IntervalWriter implements Writer {
        private final ByteBuffersDataOutput buffer = new ByteBuffersDataOutput();
        private final List<SkipAccumulator> accumulators = new ArrayList<>();

        private long globalMaxValue = Long.MIN_VALUE;
        private long globalMinValue = Long.MAX_VALUE;
        private int globalDocCount = 0;
        private int maxDocId = -1;
        private int globalMaxValueCount = 0;

        int currentDoc;
        int currentValueCount;
        private int valueIndex;

        @Override
        public final void startDoc(int doc, int valueCount) {
            currentDoc = doc;
            currentValueCount = valueCount;
            valueIndex = 0;
            globalMaxValueCount = Math.max(globalMaxValueCount, valueCount);
        }

        @Override
        public final void add(long value) {
            if (valueIndex == 0) {
                startValues(value);
            }
            valueIndex++;
            current().accumulate(value);
        }

        /** Places the current document, whose first value is {@code firstValue}, in an interval. */
        abstract void startValues(long firstValue);

        /** The interval the current document is in. */
        abstract SkipAccumulator current();

        /** Closes the intervals still open. */
        abstract void flush();

        /** Appends an interval, in document order. */
        final void emit(SkipAccumulator interval) {
            globalMaxValue = Math.max(globalMaxValue, interval.maxValue);
            globalMinValue = Math.min(globalMinValue, interval.minValue);
            globalDocCount += interval.docCount;
            maxDocId = interval.maxDocID;
            accumulators.add(interval);
            if (accumulators.size() == MAX_ACCUMULATORS) {
                try {
                    writeLevels(accumulators, buffer);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                accumulators.clear();
            }
        }

        @Override
        public final NumericColumnMetadata.Skipper finish(IndexOutput data) throws IOException {
            flush();
            if (accumulators.isEmpty() == false) {
                writeLevels(accumulators, buffer);
            }
            final long start = data.getFilePointer();
            buffer.copyTo(data);
            return new NumericColumnMetadata.Skipper(
                start,
                data.getFilePointer() - start,
                globalMinValue,
                globalMaxValue,
                globalDocCount,
                maxDocId,
                globalMaxValueCount,
                MULTI_LEVEL_ID
            );
        }
    }

    /** Intervals of {@link #INTERVAL_SIZE} documents, for a column not written in document order. */
    private static final class CountWriter extends IntervalWriter {
        private SkipAccumulator accumulator;

        @Override
        void startValues(long firstValue) {
            // The interval boundary is decided from the document's first value.
            if (accumulator != null && accumulator.isDone(currentValueCount, firstValue, currentDoc)) {
                emit(accumulator);
                accumulator = null;
            }
            if (accumulator == null) {
                accumulator = new SkipAccumulator(currentDoc);
            }
            accumulator.nextDoc(currentDoc, currentValueCount);
        }

        @Override
        SkipAccumulator current() {
            return accumulator;
        }

        @Override
        void flush() {
            if (accumulator != null) {
                emit(accumulator);
                accumulator = null;
            }
        }
    }

    /**
     * Intervals that follow the block windows. A window's documents are gathered in slices of {@link #INTERVAL_SIZE}
     * doc ids, and what becomes of them is decided once the window is over: a window holding at least half an
     * interval's documents gives one interval per slice; a sparser window joins the run of whole windows before it
     * until the run holds that many; a full window of one constant value joins a run of the same value.
     */
    private static final class WindowWriter extends IntervalWriter {
        private final BlockWindows windows;
        private final int sliceShift;
        private final List<SkipAccumulator> slices = new ArrayList<>();
        private int window = -1;
        private int slice = -1;
        /** A run of whole windows not written yet, or null. */
        private SkipAccumulator run;
        private boolean constantRun;

        WindowWriter(BlockWindows windows) {
            this.windows = windows;
            this.sliceShift = Integer.numberOfTrailingZeros(Math.min(windows.size(), INTERVAL_SIZE));
        }

        @Override
        void startValues(long firstValue) {
            final int docWindow = windows.windowOf(currentDoc);
            if (docWindow != window) {
                closeWindow();
                window = docWindow;
            }
            final int docSlice = currentDoc >>> sliceShift;
            if (docSlice != slice) {
                slices.add(new SkipAccumulator(currentDoc));
                slice = docSlice;
            }
            current().nextDoc(currentDoc, currentValueCount);
        }

        @Override
        SkipAccumulator current() {
            return slices.getLast();
        }

        @Override
        void flush() {
            closeWindow();
            closeRun();
        }

        private void closeWindow() {
            if (slices.isEmpty()) {
                return;
            }
            final SkipAccumulator whole = SkipAccumulator.merge(slices, 0, slices.size());
            if (whole.docCount == windows.size() && whole.multiValued == false && whole.minValue == whole.maxValue) {
                if (run == null || constantRun == false || run.minValue != whole.minValue || run.maxDocID + 1 != whole.minDocID) {
                    closeRun();
                    run = whole;
                    constantRun = true;
                } else {
                    run.accumulate(whole);
                }
            } else if (whole.docCount >= INTERVAL_SIZE / 2) {
                closeRun();
                for (SkipAccumulator s : slices) {
                    emit(s);
                }
            } else {
                if (constantRun) {
                    closeRun();
                }
                if (run == null) {
                    run = whole;
                } else {
                    run.accumulate(whole);
                }
                if (run.docCount >= INTERVAL_SIZE / 2) {
                    closeRun();
                }
            }
            slices.clear();
            slice = -1;
        }

        private void closeRun() {
            if (run != null) {
                emit(run);
                run = null;
            }
            constantRun = false;
        }
    }

    private static void writeLevels(List<SkipAccumulator> accumulators, DataOutput data) throws IOException {
        final List<List<SkipAccumulator>> levels = new ArrayList<>(MAX_LEVEL);
        levels.add(accumulators);
        for (int i = 0; i < MAX_LEVEL - 1; i++) {
            levels.add(buildLevel(levels.get(i)));
        }
        final int total = accumulators.size();
        for (int index = 0; index < total; index++) {
            final int entryLevels = levelsAt(index, total);
            data.writeByte((byte) entryLevels);
            for (int level = entryLevels - 1; level >= 0; level--) {
                final SkipAccumulator acc = levels.get(level).get(index >> (LEVEL_SHIFT * level));
                data.writeInt(acc.maxDocID);
                data.writeInt(acc.minDocID);
                data.writeLong(acc.maxValue);
                data.writeLong(acc.minValue);
                data.writeInt(acc.docCount);
            }
        }
    }

    private static List<SkipAccumulator> buildLevel(List<SkipAccumulator> accumulators) {
        final int levelSize = 1 << LEVEL_SHIFT;
        final List<SkipAccumulator> collector = new ArrayList<>();
        for (int i = 0; i < accumulators.size() - levelSize + 1; i += levelSize) {
            collector.add(SkipAccumulator.merge(accumulators, i, levelSize));
        }
        return collector;
    }

    private static int levelsAt(int index, int size) {
        if (Integer.numberOfTrailingZeros(index) >= LEVEL_SHIFT) {
            final int left = size - index;
            for (int level = MAX_LEVEL - 1; level > 0; level--) {
                final int intervals = 1 << (LEVEL_SHIFT * level);
                if (left >= intervals && index % intervals == 0) {
                    return level + 1;
                }
            }
        }
        return 1;
    }

    private static final class SkipAccumulator {
        int minDocID;
        int maxDocID;
        int docCount;
        boolean multiValued;
        long minValue = Long.MAX_VALUE;
        long maxValue = Long.MIN_VALUE;

        SkipAccumulator(int docID) {
            minDocID = docID;
        }

        boolean isDone(int valueCount, long nextValue, int nextDoc) {
            if (docCount < INTERVAL_SIZE) {
                return false;
            }
            // Keep extending only while the interval stays a single dense constant run.
            return valueCount > 1 || minValue != maxValue || minValue != nextValue || docCount != nextDoc - minDocID;
        }

        void accumulate(long value) {
            minValue = Math.min(minValue, value);
            maxValue = Math.max(maxValue, value);
        }

        void accumulate(SkipAccumulator other) {
            maxDocID = other.maxDocID;
            minValue = Math.min(minValue, other.minValue);
            maxValue = Math.max(maxValue, other.maxValue);
            docCount += other.docCount;
            multiValued |= other.multiValued;
        }

        void nextDoc(int docID, int valueCount) {
            maxDocID = docID;
            docCount++;
            multiValued |= valueCount > 1;
        }

        static SkipAccumulator merge(List<SkipAccumulator> list, int index, int length) {
            final SkipAccumulator acc = new SkipAccumulator(list.get(index).minDocID);
            for (int i = 0; i < length; i++) {
                acc.accumulate(list.get(index + i));
            }
            return acc;
        }
    }
}
