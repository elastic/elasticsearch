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
import org.elasticsearch.common.breaker.CircuitBreaker;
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
 * A leaf of a list inside the element can only be used to count elements: its bits are one per entry of the outer list, but
 * its pages have one position per value of the inner list.
 */
final class ChildPageReader implements PageReader, Releasable {

    /** Levels decoded at a time; keeps the masks small however large a page is. */
    private static final int CHUNK = 4096;

    private final PageReader pages;
    private final ColumnDescriptor descriptor;
    private final String name;
    private final String fileLocation;
    private final long totalLevels;
    private long levelsRead;

    private final EntryBits rowStarts;
    private final DefinitionLevels definitionLevels;

    private final Levels rows;
    private final Entries entries;

    /**
     * @param listDepth        how many lists the list whose entries are the positions is in, itself included
     * @param definitionLevels gets the definition levels of each page that is read
     */
    ChildPageReader(
        PageReader pages,
        ColumnDescriptor descriptor,
        String name,
        String fileLocation,
        int listDepth,
        CircuitBreaker breaker,
        DefinitionLevels definitionLevels
    ) {
        assert listDepth >= 1 && descriptor.getMaxRepetitionLevel() >= listDepth : name + " is not below [" + listDepth + "] lists";
        this.pages = pages;
        this.descriptor = descriptor;
        this.name = name;
        this.fileLocation = fileLocation;
        this.totalLevels = pages.getTotalValueCount();
        this.rowStarts = new EntryBits(breaker);
        this.definitionLevels = definitionLevels;
        this.rows = new Levels("repetition", breaker);
        this.entries = descriptor.getMaxRepetitionLevel() > listDepth ? new EntriesAroundAnInnerList(listDepth, breaker) : new Entries();
    }

    /** Which of the entries read and not yet dropped start a row. */
    EntryBits rowStarts() {
        return rowStarts;
    }

    boolean allPagesRead() {
        return levelsRead >= totalLevels;
    }

    void drop(int count) {
        rowStarts.drop(count);
    }

    @Override
    public DictionaryPage readDictionaryPage() {
        return pages.readDictionaryPage();
    }

    @Override
    public long getTotalValueCount() {
        return totalLevels;
    }

    @Override
    public DataPage readPage() {
        DataPage page = pages.readPage();
        if (page == null) {
            assert allPagesRead() : "[" + name + "] has [" + levelsRead + "] of [" + totalLevels + "] entries";
            return null;
        }
        try {
            return switch (page) {
                case DataPageV1 v1 -> flatten(v1);
                case DataPageV2 v2 -> flatten(v2);
                default -> throw new IllegalArgumentException("Unexpected page type: " + page.getClass().getName());
            };
        } catch (IOException | IllegalArgumentException e) {
            throw ParquetReadFailures.wrap(e, "Failed to read the levels of [" + name + "] in [" + fileLocation + "]");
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
        int maxRep = descriptor.getMaxRepetitionLevel();
        rows.init(repetitionLevels, maxRep, 1, lengthPrefixed);
        entries.startPage(repetitionLevels, maxRep, lengthPrefixed);
        definitionLevels.startPage(definitions, descriptor.getMaxDefinitionLevel(), lengthPrefixed);
        for (int left = count; left > 0; left -= CHUNK) {
            int chunk = Math.min(CHUNK, left);
            rows.read(chunk);
            entries.readChunk(chunk);
            definitionLevels.readChunk(chunk);
            for (int w = 0, at = 0; at < chunk; w++, at += 64) {
                int bits = Math.min(64, chunk - at);
                long entry = entries.word(w, bits);
                rowStarts.appendSelected(rows.word(w), entry);
                definitionLevels.append(w, entry);
            }
        }
        levelsRead += count;
    }

    @Override
    public void close() {
        Releasables.close(rowStarts, rows, entries);
    }

    /** What is made of the definition levels, which are read in step with the repetition levels. */
    interface DefinitionLevels {

        /** For a leaf whose definition levels only its own decoder needs. */
        DefinitionLevels IGNORED = new DefinitionLevels() {
            @Override
            public void startPage(ByteBuffer definitionLevels, int maxDefLevel, boolean lengthPrefixed) {}

            @Override
            public void readChunk(int levels) {}

            @Override
            public void append(int word, long entries) {}
        };

        void startPage(ByteBuffer definitionLevels, int maxDefLevel, boolean lengthPrefixed);

        void readChunk(int levels);

        /** Takes the {@code word}th 64 levels of the chunk, of which {@code entries} are entries of the list. */
        void append(int word, long entries);
    }

    /** Which levels are entries of the list: all of them. */
    private static class Entries implements Releasable {

        void startPage(ByteBuffer repetitionLevels, int maxRepLevel, boolean lengthPrefixed) {}

        void readChunk(int levels) {}

        /** The {@code index}th 64 levels of the chunk, of which it has {@code count}. */
        long word(int index, int count) {
            return -1L >>> -count;
        }

        @Override
        public void close() {}
    }

    /** A level above the list's depth continues a list inside its element, and is no entry of the list. */
    private static final class EntriesAroundAnInnerList extends Entries {
        private final Levels levels;
        /** A repetition level below this one starts an entry of the list. */
        private final int startsBelow;

        EntriesAroundAnInnerList(int listDepth, CircuitBreaker breaker) {
            this.levels = new Levels("repetition", breaker);
            this.startsBelow = listDepth + 1;
        }

        @Override
        void startPage(ByteBuffer repetitionLevels, int maxRepLevel, boolean lengthPrefixed) {
            levels.init(repetitionLevels, maxRepLevel, startsBelow, lengthPrefixed);
        }

        @Override
        void readChunk(int count) {
            levels.read(count);
        }

        @Override
        long word(int index, int count) {
            return levels.word(index);
        }

        @Override
        public void close() {
            levels.close();
        }
    }

    /**
     * A run over one page's levels that marks the ones below a threshold. The decoder copies a run of packed levels before
     * unpacking it and keeps the copy for the next page, so the levels of the largest page so far are charged until this closes.
     */
    static final class Levels implements Releasable {
        private static final String LABEL = "parquet list levels";

        private final DefinitionLevelDecoder decoder = new DefinitionLevelDecoder();
        private final WordMask mask = new WordMask();
        private final String kind;
        private final CircuitBreaker breaker;
        private long charged;

        /** @param kind {@code repetition} or {@code definition}, to say which levels a page has wrong */
        Levels(String kind, CircuitBreaker breaker) {
            this.kind = kind;
            this.breaker = breaker;
        }

        void init(ByteBuffer levels, int maxLevel, int threshold, boolean lengthPrefixed) {
            try {
                decoder.init(levels, maxLevel, threshold, lengthPrefixed);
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
            mask.reset(count);
            try {
                decoder.readBatch(count, mask, 0);
            } catch (IllegalArgumentException e) {
                throw wrongLevels(e);
            }
        }

        private IllegalArgumentException wrongLevels(IllegalArgumentException e) {
            return new IllegalArgumentException(kind + " levels: " + e.getMessage(), e);
        }

        /** The {@code index}th 64 of the levels last read, as bits that are set for the ones below the threshold. */
        long word(int index) {
            return mask.wordAt(index);
        }
    }
}
