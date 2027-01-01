/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.es95.runtable;

import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.store.ByteArrayDataInput;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.LongValues;
import org.apache.lucene.util.packed.DirectMonotonicReader;
import org.apache.lucene.util.packed.DirectMonotonicWriter;
import org.apache.lucene.util.packed.DirectReader;
import org.apache.lucene.util.packed.DirectWriter;
import org.elasticsearch.common.lucene.store.ByteArrayIndexInput;
import org.elasticsearch.index.codec.tsdb.SortedSetOrdinalPrefetcher;

import java.io.IOException;

import static org.elasticsearch.index.codec.tsdb.es95.runtable.SortedRunTableLayout.MAX_ORD_READ_BYTES;
import static org.elasticsearch.index.codec.tsdb.es95.runtable.SortedRunTableLayout.START_DOCS_BLOCK_SHIFT;

/**
 * Reads and writes the run-table layout of a multi-valued ordinal stream. Unlike the blocked layout it needs
 * no per-doc addresses table: every doc of a run shares the run's set, so a per-run offset delimits it.
 *
 * <p>Wire format:
 * <ul>
 *   <li>meta: {@code numDocsWithField} (vint), {@code numValues} (vlong), {@code numRuns}, {@code valueCount} and
 *       {@code numOrds} (the length of {@code ordStream[]}) as vints, the {@link DirectMonotonicReader.Meta} of
 *       {@code startDoc[]} and of {@code setOffset[]}, then the absolute data offset and the byte lengths of
 *       {@code startDoc[]} and {@code setOffset[]} as vlongs;</li>
 *   <li>data: {@code startDoc[]}, the first doc of every run, and {@code setOffset[]}, the start of every run's
 *       set in {@code ordStream[]} plus a final fencepost, both via {@link DirectMonotonicWriter}; then
 *       {@code ordStream[]}, the ascending sets of all runs back to back, via {@link DirectWriter} at
 *       {@code bitsRequired(valueCount - 1)} bits per ordinal. All three are read off-heap from random-access
 *       slices.</li>
 * </ul>
 */
public final class SortedSetRunTableLayout {

    private SortedSetRunTableLayout() {}

    /**
     * The parsed metadata of one field's run table. {@link #readMeta} builds it when the segment opens,
     * because the monotonic column metadata can only be read from the meta stream then, and {@link #open}
     * uses it every time the field's doc values are opened.
     *
     * @param numDocsWithField number of docs with at least one value
     * @param numValues        total number of values over all docs
     * @param numRuns          number of runs, runs of docs without a value included
     * @param valueCount       the field's value count {@code K}; every ordinal is in {@code [0, K)}
     * @param numOrds          length of {@code ordStream[]}
     * @param startDocsMeta    metadata of the {@code startDoc[]} monotonic column
     * @param setOffsetsMeta   metadata of the {@code setOffset[]} monotonic column, {@code numRuns + 1} entries
     * @param startDocBlocks   where the blocks of {@code startDoc[]} are and which docs they can cover
     * @param setOffsetBlocks  where the entries of {@code setOffset[]} are
     * @param dataStart        absolute data offset of {@code startDoc[]}; the other columns follow it
     * @param startDocsLength  byte length of {@code startDoc[]}
     * @param setOffsetsLength byte length of {@code setOffset[]}
     */
    public record Meta(
        int numDocsWithField,
        long numValues,
        int numRuns,
        int valueCount,
        int numOrds,
        DirectMonotonicReader.Meta startDocsMeta,
        DirectMonotonicReader.Meta setOffsetsMeta,
        MonotonicBlocks startDocBlocks,
        MonotonicBlocks setOffsetBlocks,
        long dataStart,
        long startDocsLength,
        long setOffsetsLength
    ) {
        /**
         * Byte length of the field's run table in the data file: {@code startDoc[]} and {@code setOffset[]} followed by
         * {@code ordStream[]}.
         */
        public long dataLength() {
            return startDocsLength + setOffsetsLength + DirectWriter.bytesRequired(numOrds, bitsPerOrd(valueCount));
        }
    }

    /** Writes the runs collected by {@code runTable}. */
    public static void encode(
        final RunTableSortedSetOrdinalWriter runTable,
        int numDocsWithField,
        long numValues,
        final IndexOutput data,
        final IndexOutput meta
    ) throws IOException {
        final int numRuns = runTable.numRuns();
        final int numOrds = runTable.numOrds();
        final int[] startDocs = runTable.runStartDocs();
        final int[] setStarts = runTable.runSetStarts();
        final int[] ords = runTable.ords();

        meta.writeVInt(numDocsWithField);
        meta.writeVLong(numValues);
        meta.writeVInt(numRuns);
        meta.writeVInt(runTable.valueCount());
        meta.writeVInt(numOrds);

        final long dataStart = data.getFilePointer();
        final DirectMonotonicWriter startDocsWriter = DirectMonotonicWriter.getInstance(meta, data, numRuns, START_DOCS_BLOCK_SHIFT);
        for (int run = 0; run < numRuns; run++) {
            startDocsWriter.add(startDocs[run]);
        }
        startDocsWriter.finish();
        final long setOffsetsStart = data.getFilePointer();

        final DirectMonotonicWriter setOffsetsWriter = DirectMonotonicWriter.getInstance(meta, data, numRuns + 1L, START_DOCS_BLOCK_SHIFT);
        for (int run = 0; run < numRuns; run++) {
            setOffsetsWriter.add(setStarts[run]);
        }
        setOffsetsWriter.add(numOrds);
        setOffsetsWriter.finish();

        meta.writeVLong(dataStart);
        meta.writeVLong(setOffsetsStart - dataStart);
        meta.writeVLong(data.getFilePointer() - setOffsetsStart);

        final DirectWriter ordsWriter = DirectWriter.getInstance(data, numOrds, bitsPerOrd(runTable.valueCount()));
        for (int i = 0; i < numOrds; i++) {
            ordsWriter.add(ords[i]);
        }
        ordsWriter.finish();
    }

    /** Reads the metadata {@link #encode} wrote, leaving {@code meta} right after it. */
    public static Meta readMeta(final IndexInput meta) throws IOException {
        final int numDocsWithField = meta.readVInt();
        final long numValues = meta.readVLong();
        final int numRuns = meta.readVInt();
        final int valueCount = meta.readVInt();
        final int numOrds = meta.readVInt();
        // The metadata of both monotonic columns is read twice, once by Lucene and once for the block bounds, and the
        // meta stream only reads forwards.
        final byte[] startDocsMetaBytes = new byte[MonotonicBlocks.metaBytes(numRuns, START_DOCS_BLOCK_SHIFT)];
        meta.readBytes(startDocsMetaBytes, 0, startDocsMetaBytes.length);
        final byte[] setOffsetsMetaBytes = new byte[MonotonicBlocks.metaBytes(numRuns + 1L, START_DOCS_BLOCK_SHIFT)];
        meta.readBytes(setOffsetsMetaBytes, 0, setOffsetsMetaBytes.length);
        final DirectMonotonicReader.Meta startDocsMeta = DirectMonotonicReader.loadMeta(
            new ByteArrayIndexInput("startDocs meta", startDocsMetaBytes),
            numRuns,
            START_DOCS_BLOCK_SHIFT
        );
        final DirectMonotonicReader.Meta setOffsetsMeta = DirectMonotonicReader.loadMeta(
            new ByteArrayIndexInput("setOffsets meta", setOffsetsMetaBytes),
            numRuns + 1L,
            START_DOCS_BLOCK_SHIFT
        );
        final long dataStart = meta.readVLong();
        final long startDocsLength = meta.readVLong();
        final long setOffsetsLength = meta.readVLong();
        final MonotonicBlocks startDocBlocks = MonotonicBlocks.read(
            new ByteArrayDataInput(startDocsMetaBytes),
            numRuns,
            START_DOCS_BLOCK_SHIFT,
            startDocsLength
        );
        final MonotonicBlocks setOffsetBlocks = MonotonicBlocks.read(
            new ByteArrayDataInput(setOffsetsMetaBytes),
            numRuns + 1L,
            START_DOCS_BLOCK_SHIFT,
            setOffsetsLength
        );
        return new Meta(
            numDocsWithField,
            numValues,
            numRuns,
            valueCount,
            numOrds,
            startDocsMeta,
            setOffsetsMeta,
            startDocBlocks,
            setOffsetBlocks,
            dataStart,
            startDocsLength,
            setOffsetsLength
        );
    }

    /**
     * Opens the per-doc ordinal sets of the field described by {@code meta}. Each call returns an independent
     * iterator; {@code data} is only sliced, never positioned.
     */
    public static SortedNumericDocValues open(final Meta meta, final IndexInput data, int maxDoc) throws IOException {
        return new RunTableSortedSetDocValues(
            cursor(meta, data, maxDoc),
            setOffsets(meta, data),
            ordStream(meta, data),
            maxDoc,
            meta.numDocsWithField()
        );
    }

    /**
     * Opens a prefetcher of the ordinals of the field described by {@code meta}. It prefetches the blocks of
     * {@code startDoc[]} that can hold the runs of a batch, then the set bounds of those runs, then their sets,
     * so what it fetches grows with the batch rather than with the run table.
     *
     * @param data an input of the caller's own, because prefetching positions it
     */
    public static SortedSetOrdinalPrefetcher openPrefetcher(final Meta meta, final IndexInput data, int maxDoc) throws IOException {
        final RunTableCursor cursor = cursor(meta, data, maxDoc);
        final LongValues setOffsets = setOffsets(meta, data);
        final LongValues ordStream = ordStream(meta, data);
        final MonotonicBlocks setOffsetBlocks = meta.setOffsetBlocks();
        final long setOffsetsStart = meta.dataStart() + meta.startDocsLength();
        final long ordStreamStart = setOffsetsStart + meta.setOffsetsLength();
        final int bitsPerOrd = bitsPerOrd(meta.valueCount());
        final long ordStreamLength = DirectWriter.bytesRequired(meta.numOrds(), bitsPerOrd);
        return new SortedSetOrdinalPrefetcher() {
            @Override
            public boolean prefetchLocators(final int[] docs, int from, int to) throws IOException {
                return SortedRunTableLayout.prefetchStartDocBlocks(meta.startDocBlocks(), data, meta.dataStart(), docs, from, to);
            }

            @Override
            public boolean prefetchOrdinalBounds(final int[] docs, int from, int to) throws IOException {
                final PrefetchRanges ranges = new PrefetchRanges(data, setOffsetsStart);
                int previousRun = -1;
                for (int i = from; i < to; i++) {
                    // seeking backwards, to the start of a new batch, is supported by the cursor
                    cursor.seekDoc(docs[i]);
                    final int run = cursor.run();
                    if (run != previousRun) {
                        previousRun = run;
                        // a set lies between the offset of its run and the offset after it
                        for (long entry = run; entry <= run + 1L; entry++) {
                            final long start = setOffsetBlocks.entryStartOffset(entry);
                            if (start != -1) {
                                ranges.add(start, setOffsetBlocks.entryEndOffset(start));
                            }
                        }
                    }
                }
                return ranges.finish();
            }

            @Override
            public boolean prefetchOrdinals(final int[] docs, int from, int to) throws IOException {
                final PrefetchRanges ranges = new PrefetchRanges(data, ordStreamStart);
                int previousRun = -1;
                for (int i = from; i < to; i++) {
                    cursor.seekDoc(docs[i]);
                    final int run = cursor.run();
                    if (run != previousRun) {
                        previousRun = run;
                        final long setStart = setOffsets.get(run);
                        final long setEnd = setOffsets.get(run + 1L);
                        if (setEnd > setStart) {
                            final long lastOrdStart = ((setEnd - 1) * bitsPerOrd) >>> 3;
                            ranges.add((setStart * bitsPerOrd) >>> 3, Math.min(ordStreamLength, lastOrdStart + MAX_ORD_READ_BYTES));
                        }
                    }
                }
                return ranges.finish();
            }

            @Override
            public long[] resolve(final int[] docs, int from, int to) {
                long[] ords = new long[to - from];
                int count = 0;
                for (int i = from; i < to; i++) {
                    cursor.seekDoc(docs[i]);
                    final int run = cursor.run();
                    final long setStart = setOffsets.get(run);
                    final long setEnd = setOffsets.get(run + 1L);
                    ords = ArrayUtil.grow(ords, Math.toIntExact(count + setEnd - setStart));
                    for (long ord = setStart; ord < setEnd; ord++) {
                        ords[count++] = ordStream.get(ord);
                    }
                }
                return ArrayUtil.copyOfSubArray(ords, 0, count);
            }
        };
    }

    private static RunTableCursor cursor(final Meta meta, final IndexInput data, int maxDoc) throws IOException {
        final LongValues startDocs = DirectMonotonicReader.getInstance(
            meta.startDocsMeta(),
            data.randomAccessSlice(meta.dataStart(), meta.startDocsLength())
        );
        return new RunTableCursor(startDocs, meta.numRuns(), maxDoc, meta.startDocBlocks());
    }

    private static LongValues setOffsets(final Meta meta, final IndexInput data) throws IOException {
        return DirectMonotonicReader.getInstance(
            meta.setOffsetsMeta(),
            data.randomAccessSlice(meta.dataStart() + meta.startDocsLength(), meta.setOffsetsLength())
        );
    }

    private static LongValues ordStream(final Meta meta, final IndexInput data) throws IOException {
        final int bitsPerOrd = bitsPerOrd(meta.valueCount());
        return DirectReader.getInstance(
            data.randomAccessSlice(
                meta.dataStart() + meta.startDocsLength() + meta.setOffsetsLength(),
                DirectWriter.bytesRequired(meta.numOrds(), bitsPerOrd)
            ),
            bitsPerOrd
        );
    }

    private static int bitsPerOrd(int valueCount) {
        return DirectWriter.bitsRequired(valueCount - 1);
    }
}
