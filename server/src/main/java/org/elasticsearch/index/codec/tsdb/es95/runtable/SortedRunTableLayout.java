/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.es95.runtable;

import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.store.ByteArrayDataInput;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.LongValues;
import org.apache.lucene.util.packed.DirectMonotonicReader;
import org.apache.lucene.util.packed.DirectMonotonicWriter;
import org.apache.lucene.util.packed.DirectReader;
import org.apache.lucene.util.packed.DirectWriter;
import org.elasticsearch.common.lucene.store.ByteArrayIndexInput;
import org.elasticsearch.index.codec.tsdb.OrdinalPrefetcher;

import java.io.IOException;

/**
 * Reads and writes the run-table layout of a single-valued ordinal stream.
 *
 * <p>Wire format:
 * <ul>
 *   <li>meta: {@code numDocsWithField}, {@code numRuns}, {@code valueCount} and {@code maxOrd} (the
 *       largest ordinal written, the sentinel included) as vints, the {@link DirectMonotonicReader.Meta}
 *       of {@code startDoc[]}, then the absolute data offset and the byte length of {@code startDoc[]}
 *       as vlongs;</li>
 *   <li>data: {@code startDoc[]}, the first doc of every run, via {@link DirectMonotonicWriter}, then
 *       {@code ordPerRun[]} via {@link DirectWriter} at {@code bitsRequired(maxOrd)} bits per run. Both
 *       are read off-heap from random-access slices.</li>
 * </ul>
 */
public final class SortedRunTableLayout {

    /** Block shift of the {@code startDoc[]} column, shared with {@link SortedSetRunTableLayout}. */
    static final int START_DOCS_BLOCK_SHIFT = 16;

    /** The most bytes one read of a packed ordinal touches. */
    private static final int MAX_ORD_READ_BYTES = Long.BYTES;

    /** Ordinals this close to each other are prefetched as one range: fetching the gap is cheaper than a second request. */
    private static final int PREFETCH_MERGE_GAP_BYTES = 4096;

    private SortedRunTableLayout() {}

    /**
     * The parsed metadata of one field's run table. {@link #readMeta} builds it when the segment opens,
     * because the {@code startDoc[]} metadata can only be read from the meta stream then, and
     * {@link #open} uses it every time the field's doc values are opened.
     *
     * @param numDocsWithField number of docs with a value
     * @param numRuns          number of runs, sentinel runs included
     * @param valueCount       the field's value count {@code K}, which is also the sentinel ordinal
     * @param maxOrd           largest ordinal written, the sentinel included; sizes {@code ordPerRun[]}
     * @param startDocsMeta    metadata of the {@code startDoc[]} monotonic column
     * @param startDocBlocks   where the blocks of {@code startDoc[]} are and which docs they can cover
     * @param dataStart        absolute data offset of {@code startDoc[]}; {@code ordPerRun[]} follows it
     * @param startDocsLength  byte length of {@code startDoc[]}
     */
    public record Meta(
        int numDocsWithField,
        int numRuns,
        int valueCount,
        int maxOrd,
        DirectMonotonicReader.Meta startDocsMeta,
        StartDocBlocks startDocBlocks,
        long dataStart,
        long startDocsLength
    ) {
        /** Byte length of the field's run table in the data file: {@code startDoc[]} followed by {@code ordPerRun[]}. */
        public long dataLength() {
            return startDocsLength + DirectWriter.bytesRequired(numRuns, DirectWriter.bitsRequired(maxOrd));
        }
    }

    /** Writes the runs collected by {@code runTable}. */
    public static void encode(
        final RunTableSortedOrdinalWriter runTable,
        int numDocsWithField,
        final IndexOutput data,
        final IndexOutput meta
    ) throws IOException {
        final int numRuns = runTable.numRuns();
        final int[] startDocs = runTable.runStartDocs();
        final int[] runOrds = runTable.runOrds();
        final int maxOrd = runTable.maxOrdWritten();

        meta.writeVInt(numDocsWithField);
        meta.writeVInt(numRuns);
        meta.writeVInt(runTable.valueCount());
        meta.writeVInt(maxOrd);

        final long dataStart = data.getFilePointer();
        final DirectMonotonicWriter startDocsWriter = DirectMonotonicWriter.getInstance(meta, data, numRuns, START_DOCS_BLOCK_SHIFT);
        for (int run = 0; run < numRuns; run++) {
            startDocsWriter.add(startDocs[run]);
        }
        startDocsWriter.finish();
        meta.writeVLong(dataStart);
        meta.writeVLong(data.getFilePointer() - dataStart);

        final DirectWriter ordsWriter = DirectWriter.getInstance(data, numRuns, DirectWriter.bitsRequired(maxOrd));
        for (int run = 0; run < numRuns; run++) {
            ordsWriter.add(runOrds[run]);
        }
        ordsWriter.finish();
    }

    /** Reads the metadata {@link #encode} wrote, leaving {@code meta} right after it. */
    public static Meta readMeta(final IndexInput meta) throws IOException {
        final int numDocsWithField = meta.readVInt();
        final int numRuns = meta.readVInt();
        final int valueCount = meta.readVInt();
        final int maxOrd = meta.readVInt();
        // The metadata of startDoc[] is read twice, once by Lucene and once for the block bounds, and the meta stream
        // only reads forwards.
        final byte[] startDocsMetaBytes = new byte[StartDocBlocks.metaBytes(numRuns, START_DOCS_BLOCK_SHIFT)];
        meta.readBytes(startDocsMetaBytes, 0, startDocsMetaBytes.length);
        final DirectMonotonicReader.Meta startDocsMeta = DirectMonotonicReader.loadMeta(
            new ByteArrayIndexInput("startDocs meta", startDocsMetaBytes),
            numRuns,
            START_DOCS_BLOCK_SHIFT
        );
        final long dataStart = meta.readVLong();
        final long startDocsLength = meta.readVLong();
        final StartDocBlocks startDocBlocks = StartDocBlocks.read(
            new ByteArrayDataInput(startDocsMetaBytes),
            numRuns,
            START_DOCS_BLOCK_SHIFT,
            startDocsLength
        );
        return new Meta(numDocsWithField, numRuns, valueCount, maxOrd, startDocsMeta, startDocBlocks, dataStart, startDocsLength);
    }

    /**
     * Opens the per-doc ordinals of the field described by {@code meta}. Each call returns an independent
     * iterator; {@code data} is only sliced, never positioned.
     */
    public static NumericDocValues open(final Meta meta, final IndexInput data, int maxDoc) throws IOException {
        return new RunTableSortedDocValues(
            cursor(meta, data, maxDoc),
            ordsPerRun(meta, data),
            maxDoc,
            meta.valueCount(),
            meta.numDocsWithField()
        );
    }

    /**
     * Opens a prefetcher of the ordinals of the field described by {@code meta}. It prefetches the blocks of
     * {@code startDoc[]} that can hold the runs of a batch, then the ordinals of those runs, so what it fetches
     * grows with the batch rather than with the run table.
     *
     * @param data an input of the caller's own, because prefetching positions it
     */
    public static OrdinalPrefetcher openPrefetcher(final Meta meta, final IndexInput data, int maxDoc) throws IOException {
        final RunTableCursor cursor = cursor(meta, data, maxDoc);
        final LongValues ordsPerRun = ordsPerRun(meta, data);
        final StartDocBlocks blocks = meta.startDocBlocks();
        final int bitsPerOrd = DirectWriter.bitsRequired(meta.maxOrd());
        final long ordsStart = meta.dataStart() + meta.startDocsLength();
        final long ordsLength = DirectWriter.bytesRequired(meta.numRuns(), bitsPerOrd);
        final int sentinel = meta.valueCount();
        return new OrdinalPrefetcher() {
            @Override
            public boolean prefetchLocators(final int[] docs, int from, int to) throws IOException {
                if (from == to) {
                    return false;
                }
                final long start = blocks.startOffset(docs[from]);
                final long end = blocks.endOffset(docs[to - 1]);
                // a block whose runs are evenly spaced has no bytes
                if (start == end) {
                    return false;
                }
                data.prefetch(meta.dataStart() + start, end - start);
                return true;
            }

            @Override
            public boolean prefetchOrdinals(final int[] docs, int from, int to) throws IOException {
                // The ordinals of the runs of the batch, as byte ranges: neighbouring ones are fetched together.
                long start = -1;
                long end = -1;
                for (int i = from; i < to; i++) {
                    // seeking backwards, to the start of a new batch, is supported by the cursor
                    cursor.seekDoc(docs[i]);
                    final long ordStart = ((long) cursor.run() * bitsPerOrd) >>> 3;
                    final long ordEnd = Math.min(ordsLength, ordStart + MAX_ORD_READ_BYTES);
                    if (start == -1) {
                        start = ordStart;
                    } else if (ordStart > end + PREFETCH_MERGE_GAP_BYTES) {
                        data.prefetch(ordsStart + start, end - start);
                        start = ordStart;
                    }
                    end = ordEnd;
                }
                if (start == -1) {
                    return false;
                }
                data.prefetch(ordsStart + start, end - start);
                return true;
            }

            @Override
            public int resolve(final int[] docs, int from, int to, final long[] ords) {
                int count = 0;
                for (int i = from; i < to; i++) {
                    cursor.seekDoc(docs[i]);
                    final long ord = ordsPerRun.get(cursor.run());
                    if (ord != sentinel) {
                        ords[count++] = ord;
                    }
                }
                return count;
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

    private static LongValues ordsPerRun(final Meta meta, final IndexInput data) throws IOException {
        final int bitsPerOrd = DirectWriter.bitsRequired(meta.maxOrd());
        final long ordsStart = meta.dataStart() + meta.startDocsLength();
        return DirectReader.getInstance(
            data.randomAccessSlice(ordsStart, DirectWriter.bytesRequired(meta.numRuns(), bitsPerOrd)),
            bitsPerOrd
        );
    }
}
