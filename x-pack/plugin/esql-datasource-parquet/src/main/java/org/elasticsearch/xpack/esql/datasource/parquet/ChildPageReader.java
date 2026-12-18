/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.io.ParquetDecodingException;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * The pages of one leaf below a list, as pages of a flat column with one position per list entry, so that
 * {@link PageColumnReader} can decode them. The repetition levels are taken out of each page and kept as one bit per entry:
 * whether it starts a row.
 * <p>
 * A leaf of a list inside the element can only be used to count elements: its bits are one per entry of the list whose entries
 * are the positions, but its pages have one position per value of the inner list.
 */
final class ChildPageReader implements PageReader, Releasable {

    /** Levels decoded at a time; keeps the masks small however large a page is. */
    private static final int CHUNK = 4096;

    private final PageReader pages;
    private final ColumnDescriptor descriptor;
    private final long totalLevels;
    private long levelsRead;

    private final EntryBits rowStarts;
    private final MissingElements missing;

    private final Levels rows;
    private final Entries entries;
    /** Whether the list inside the element had no entry at the last level read, for the first level of the next word. */
    private long lastWithoutInnerEntry;

    private final String name;
    private final String fileLocation;

    /**
     * @param listDepth how many lists the list whose entries are the positions is in, itself included
     * @param missing   what the definition levels of each page say of the list and its element; closed with this
     */
    ChildPageReader(
        PageReader pages,
        ColumnDescriptor descriptor,
        String name,
        String fileLocation,
        int listDepth,
        CircuitBreaker breaker,
        MissingElements missing
    ) {
        assert listDepth >= 1 && descriptor.getMaxRepetitionLevel() >= listDepth : name + " is not below [" + listDepth + "] lists";
        this.pages = pages;
        this.descriptor = descriptor;
        this.name = name;
        this.fileLocation = fileLocation;
        this.totalLevels = pages.getTotalValueCount();
        this.rowStarts = new EntryBits(breaker);
        this.missing = missing;
        // The plan says whether the leaf is in a list of the element, and the levels say where that list has entries.
        boolean innerList = missing.knowsInnerList();
        assert innerList == descriptor.getMaxRepetitionLevel() > listDepth : name + " in an inner list is " + innerList;
        this.rows = new Levels("repetition", innerList ? new int[] { 1, listDepth + 1 } : new int[] { 1 }, breaker);
        this.entries = innerList ? Entries.AROUND_AN_INNER_LIST : Entries.ALL;
    }

    /** Which of the entries read and not yet dropped start a row. */
    EntryBits rowStarts() {
        return rowStarts;
    }

    boolean allPagesRead() {
        return levelsRead >= totalLevels;
    }

    /** What the leaf says of the list and its element at the entries read and not yet dropped. */
    MissingElements missing() {
        return missing;
    }

    void drop(int count) {
        rowStarts.drop(count);
        missing.drop(count);
    }

    @Override
    public DictionaryPage readDictionaryPage() {
        try {
            return pages.readDictionaryPage();
        } catch (RuntimeException e) {
            throw failure(e);
        }
    }

    /**
     * A failure to read this leaf, with the column and the file in its message, of a kind that {@link ParquetReadFailures#wrap}
     * gives back as it is. Its levels, its pages and the values decoded from them all fail through this.
     */
    RuntimeException failure(Exception failure) {
        String context = "Failed to read Parquet column [" + name + "] in file [" + fileLocation + "]";
        Throwable e = ParquetReadFailures.unwrapJoin(failure);
        return switch (e) {
            case ParquetReadFailures.Placed placed when e instanceof RuntimeException complete -> complete;
            case IllegalArgumentException damaged -> new ListExpansionException(
                context + ": " + ParquetReadFailures.detailOf(damaged),
                damaged
            );
            case ParquetDecodingException undecodable -> new ListDecodingException(
                context + ": " + ParquetReadFailures.detailOf(undecodable),
                undecodable
            );
            default -> ParquetReadFailures.wrap(e, context);
        };
    }

    @Override
    public long getTotalValueCount() {
        return totalLevels;
    }

    /**
     * The next page, after taking its levels out of it. One page at a time, like any column: whoever decodes the values asks
     * for a page when it is done with the one before, so the bytes of that one can be given up.
     */
    @Override
    public DataPage readPage() {
        DataPage page;
        try {
            page = pages.readPage();
        } catch (RuntimeException e) {
            throw failure(e);
        }
        return flattened(page);
    }

    @Nullable
    private DataPage flattened(@Nullable DataPage page) {
        if (page == null) {
            return null;
        }
        try {
            return switch (page) {
                case DataPageV1 v1 -> flatten(v1);
                case DataPageV2 v2 -> flatten(v2);
                default -> throw new IllegalArgumentException("Unexpected page type: " + page.getClass().getName());
            };
        } catch (IOException | IllegalArgumentException e) {
            throw failure(e);
        }
    }

    private DataPage flatten(DataPageV1 page) throws IOException {
        checkEncoding("repetition", page.getRlEncoding());
        checkEncoding("definition", page.getDlEncoding());
        // Repetition levels, definition levels and values follow each other, the first two each after their length.
        ByteBuffer bytes = page.getBytes().toByteBuffer().slice().order(ByteOrder.LITTLE_ENDIAN);
        if (bytes.limit() < Integer.BYTES) {
            throw new IllegalArgumentException("the page ends before the length of its repetition levels");
        }
        long levelsEnd = Integer.toUnsignedLong(bytes.getInt(0)) + Integer.BYTES;
        if (levelsEnd > bytes.limit()) {
            throw new IllegalArgumentException("the repetition levels are longer than the page");
        }
        ByteBuffer rest = bytes.slice((int) levelsEnd, bytes.limit() - (int) levelsEnd);
        readLevels(page.getValueCount(), bytes, rest, true);
        return new DataPageV1(
            BytesInput.from(rest),
            page.getValueCount(),
            page.getUncompressedSize(),
            page.getStatistics(),
            page.getRlEncoding(),
            page.getDlEncoding(),
            page.getValueEncoding()
        );
    }

    private void checkEncoding(String levels, Encoding encoding) {
        if (encoding != Encoding.RLE) {
            throw new IllegalArgumentException("the " + levels + " levels use the unsupported encoding [" + encoding + "]");
        }
    }

    private DataPage flatten(DataPageV2 page) throws IOException {
        ByteBuffer repetitionLevels = page.getRepetitionLevels().toByteBuffer();
        readLevels(page.getValueCount(), repetitionLevels, page.getDefinitionLevels().toByteBuffer(), false);
        // Built without the page's first row index: PageColumnReader would take it for a position, and positions are entries.
        return DataPageV2.uncompressed(
            page.getRowCount(),
            page.getNullCount(),
            page.getValueCount(),
            BytesInput.empty(),
            page.getDefinitionLevels(),
            page.getDataEncoding(),
            page.getData(),
            page.getStatistics()
        );
    }

    private void readLevels(int count, ByteBuffer repetitionLevels, ByteBuffer definitions, boolean lengthPrefixed) {
        if ((long) rowStarts.size() + count > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                "the page has [" + count + "] entries after [" + rowStarts.size() + "] that are not read yet"
            );
        }
        if (levelsRead + count > totalLevels) {
            throw new IllegalArgumentException("the pages hold more than the [" + totalLevels + "] entries of the column");
        }
        rows.init(repetitionLevels, descriptor.getMaxRepetitionLevel(), lengthPrefixed);
        missing.startPage(definitions, descriptor.getMaxDefinitionLevel(), lengthPrefixed);
        for (int left = count; left > 0; left -= CHUNK) {
            int chunk = Math.min(CHUNK, left);
            rows.read(chunk);
            missing.readChunk(chunk);
            for (int w = 0, at = 0; at < chunk; w++, at += 64) {
                int bits = Math.min(64, chunk - at);
                long entry = entries.word(rows, w, bits);
                // The first level of a row group starts a row, so it is an entry whatever list the column is in.
                if (levelsRead == 0 && left == count && w == 0 && (entry & 1L) == 0) {
                    throw new IllegalArgumentException("the row group starts inside a list of an element");
                }
                lastWithoutInnerEntry = entries.lastWithoutInnerEntry(entry, missing.withoutInnerEntry(w), lastWithoutInnerEntry, bits);
                rowStarts.appendSelected(rows.word(0, w), entry);
                missing.append(w, entry);
            }
        }
        levelsRead += count;
    }

    @Override
    public void close() {
        Releasables.close(rowStarts, rows, missing);
    }

    /** Which levels of a page are entries of the list. */
    private enum Entries {
        ALL {
            @Override
            long word(Levels repetition, int index, int count) {
                return -1L >>> -count;
            }

            @Override
            long lastWithoutInnerEntry(long entries, long without, long last, int count) {
                return 0;
            }
        },
        /** A level above the list's depth continues an element's inner list, and is no entry of the expanded one. */
        AROUND_AN_INNER_LIST {
            @Override
            long word(Levels repetition, int index, int count) {
                return repetition.word(1, index);
            }

            @Override
            long lastWithoutInnerEntry(long entries, long without, long last, int count) {
                // A level that is no entry goes on in the list inside the element, which must have an entry there and before.
                long goesOn = ~entries & (-1L >>> -count);
                if ((goesOn & (without | (without << 1) | last)) != 0) {
                    throw new IllegalArgumentException("a list inside an element goes on where it has no entry");
                }
                return (without >>> (count - 1)) & 1L;
            }
        };

        /** The {@code index}th 64 levels of the chunk, of which it has {@code count}. */
        abstract long word(Levels repetition, int index, int count);

        /**
         * Checks 64 levels, of which {@code count} are read, against the list inside the element, when the leaf is in one.
         *
         * @param entries which of them are entries
         * @param without at which of them that list has no entry
         * @param last    whether it had none at the level before these
         * @return whether it has none at the last of these
         */
        abstract long lastWithoutInnerEntry(long entries, long without, long last, int count);
    }

    /**
     * A run over one page's levels that marks, in one pass, the ones below each of its thresholds. The decoder copies a run of
     * packed levels before unpacking it and keeps the copy for the next page, so the levels of the largest page so far are
     * charged until this closes.
     */
    static final class Levels implements Releasable {
        private static final String LABEL = "parquet list levels";

        private final DefinitionLevelDecoder decoder = new DefinitionLevelDecoder();
        private final int[] thresholds;
        private final WordMask[] masks;
        private final String kind;
        private final CircuitBreaker breaker;
        private long charged;

        /** @param kind {@code repetition} or {@code definition}, to say which levels a page has wrong */
        Levels(String kind, int[] thresholds, CircuitBreaker breaker) {
            this.kind = kind;
            this.thresholds = thresholds;
            this.masks = new WordMask[thresholds.length];
            for (int i = 0; i < masks.length; i++) {
                masks[i] = new WordMask();
            }
            this.breaker = breaker;
        }

        void init(ByteBuffer levels, int maxLevel, boolean lengthPrefixed) {
            try {
                decoder.init(levels, maxLevel, lengthPrefixed);
            } catch (IllegalArgumentException e) {
                throw wrongLevels(e);
            }
            long more = decoder.bytesLeft() - charged;
            if (more > 0) {
                breaker.addEstimateBytesAndMaybeBreak(more, LABEL);
                charged += more;
            }
        }

        @Override
        public void close() {
            breaker.addWithoutBreaking(-charged);
            charged = 0;
        }

        void read(int count) {
            for (WordMask mask : masks) {
                mask.reset(count);
            }
            try {
                decoder.readBelow(count, thresholds, masks);
            } catch (IllegalArgumentException e) {
                throw wrongLevels(e);
            }
        }

        private IllegalArgumentException wrongLevels(IllegalArgumentException e) {
            return new IllegalArgumentException(kind + " levels: " + e.getMessage(), e);
        }

        /** The {@code index}th 64 of the levels last read, as bits that are set for the ones below the {@code threshold}th. */
        long word(int threshold, int index) {
            return masks[threshold].wordAt(index);
        }
    }
}
