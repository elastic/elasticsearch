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
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Strings;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * The pages of one leaf below a list, as pages of a flat column with one position per list entry, so that
 * {@link PageColumnReader} can decode them. The repetition levels are taken out of each page and kept as one bit per entry:
 * whether it starts a row.
 * <p>
 * For the leaf that drives the batches, its definition levels are also kept as the entries that hold no element.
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
    private final int elementDefLevel;
    /** Entries without an element: of a null list, an empty list, or a null element. {@code null} unless asked for. */
    @Nullable
    private final EntryBits noElement;
    /** Entries of null elements. {@code null} unless asked for and an element can be null. */
    @Nullable
    private final EntryBits nullElement;

    private final Levels rows = new Levels();
    private final Levels entries = new Levels();
    private final Levels elements = new Levels();
    private final Levels lists = new Levels();

    /** @param referenceOf the list whose missing elements are recorded, {@code null} to record only row starts */
    ChildPageReader(
        PageReader pages,
        ColumnDescriptor descriptor,
        String name,
        String fileLocation,
        CircuitBreaker breaker,
        @Nullable ElementLeaves.Plan referenceOf
    ) {
        this.pages = pages;
        this.descriptor = descriptor;
        this.name = name;
        this.fileLocation = fileLocation;
        this.totalLevels = pages.getTotalValueCount();
        this.rowStarts = new EntryBits(breaker);
        this.elementDefLevel = referenceOf == null ? 0 : referenceOf.elementDefLevel();
        this.noElement = referenceOf == null ? null : new EntryBits(breaker);
        this.nullElement = referenceOf == null || referenceOf.elementOptional() == false ? null : new EntryBits(breaker);
    }

    /** Which of the entries read and not yet dropped start a row. */
    EntryBits rowStarts() {
        return rowStarts;
    }

    @Nullable
    EntryBits noElement() {
        return noElement;
    }

    @Nullable
    EntryBits nullElement() {
        return nullElement;
    }

    boolean allPagesRead() {
        return levelsRead >= totalLevels;
    }

    void drop(int count) {
        rowStarts.drop(count);
        if (noElement != null) {
            noElement.drop(count);
        }
        if (nullElement != null) {
            nullElement.drop(count);
        }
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
            return null;
        }
        try {
            return switch (page) {
                case DataPageV1 v1 -> flatten(v1);
                case DataPageV2 v2 -> flatten(v2);
                default -> throw new IllegalArgumentException("Unexpected page type: " + page.getClass().getName());
            };
        } catch (IOException e) {
            throw ParquetReadFailures.wrap(e, "Failed to read the levels of [" + name + "] in [" + fileLocation + "]");
        }
    }

    private DataPage flatten(DataPageV1 page) throws IOException {
        if (page.getRlEncoding() != Encoding.RLE) {
            throw new IllegalArgumentException(
                Strings.format(
                    "Cannot read [%s] in file [%s]: its repetition levels use the unsupported encoding [%s]",
                    name,
                    fileLocation,
                    page.getRlEncoding()
                )
            );
        }
        // Repetition levels, definition levels and values follow each other, the first two each after their length.
        ByteBuffer bytes = page.getBytes().toByteBuffer().slice().order(ByteOrder.LITTLE_ENDIAN);
        int levelsEnd = Integer.BYTES + bytes.getInt(0);
        ByteBuffer rest = bytes.slice(levelsEnd, bytes.limit() - levelsEnd);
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

    private void readLevels(int count, ByteBuffer repetitionLevels, ByteBuffer definitionLevels, boolean lengthPrefixed) {
        int maxRep = descriptor.getMaxRepetitionLevel();
        int maxDef = descriptor.getMaxDefinitionLevel();
        // In an inner list, a level above 1 continues an element's inner list and is no entry of the expanded one.
        boolean inInnerList = maxRep > 1;
        rows.init(repetitionLevels, maxRep, 1, lengthPrefixed);
        if (inInnerList) {
            entries.init(repetitionLevels, maxRep, 2, lengthPrefixed);
        }
        if (noElement != null) {
            elements.init(definitionLevels, maxDef, elementDefLevel, lengthPrefixed);
        }
        if (nullElement != null) {
            lists.init(definitionLevels, maxDef, elementDefLevel - 1, lengthPrefixed);
        }
        for (int done = 0; done < count; done += CHUNK) {
            int chunk = Math.min(CHUNK, count - done);
            rows.read(chunk);
            if (inInnerList) {
                entries.read(chunk);
            }
            if (noElement != null) {
                elements.read(chunk);
            }
            if (nullElement != null) {
                lists.read(chunk);
            }
            for (int w = 0, at = 0; at < chunk; w++, at += 64) {
                int bits = Math.min(64, chunk - at);
                long entry = inInnerList ? entries.mask.wordAt(w) : -1L >>> -bits;
                append(rowStarts, rows.mask.wordAt(w), entry, inInnerList);
                if (noElement != null) {
                    append(noElement, elements.mask.wordAt(w), entry, inInnerList);
                }
                if (nullElement != null) {
                    append(nullElement, elements.mask.wordAt(w) & ~lists.mask.wordAt(w), entry, inInnerList);
                }
            }
        }
        levelsRead += count;
        if (levelsRead > totalLevels) {
            throw new IllegalArgumentException(
                Strings.format(
                    "[%s] in file [%s] has more than the [%d] entries its column chunk declares",
                    name,
                    fileLocation,
                    totalLevels
                )
            );
        }
    }

    private static void append(EntryBits to, long bits, long entries, boolean inInnerList) {
        to.append(inInnerList ? Long.compress(bits, entries) : bits, Long.bitCount(entries));
    }

    @Override
    public void close() {
        Releasables.close(rowStarts, noElement, nullElement);
    }

    /** A run over one page's levels that marks the ones below a threshold. */
    private static final class Levels {
        private final DefinitionLevelDecoder decoder = new DefinitionLevelDecoder();
        private final WordMask mask = new WordMask();

        void init(ByteBuffer levels, int maxLevel, int threshold, boolean lengthPrefixed) {
            decoder.init(levels, maxLevel, threshold, lengthPrefixed);
        }

        void read(int count) {
            mask.reset(count);
            decoder.readBatch(count, mask, 0);
        }
    }
}
