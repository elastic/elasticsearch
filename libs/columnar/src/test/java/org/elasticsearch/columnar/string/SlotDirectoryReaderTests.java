/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/** The directory checks that the readers of the three kinds of skip region share. */
public class SlotDirectoryReaderTests extends ESTestCase {

    private static final String SKIP_FILE = "skip";
    private static final int ENTRIES = 3;

    private record Kind(String name, PlainSkipKind kind, boolean ascending, int headerBytes, int entryBytes) {}

    private static List<Kind> kinds() {
        return List.of(
            new Kind(
                "separators",
                SortedSeparatorsSkip.INSTANCE,
                true,
                SortedSeparatorsSkip.HEADER_BYTES,
                SortedSeparatorsSkip.ENTRY_BYTES
            ),
            new Kind("filters", BloomSkip.forWriting(10), false, 0, BloomSkip.ENTRY_BYTES),
            new Kind("bounds", ChunkRangeSkip.INSTANCE, false, 0, ChunkRangeSkip.ENTRY_BYTES)
        );
    }

    public void testSlotsThatDoNotRiseAreCorrupt() throws IOException {
        for (Kind kind : kinds()) {
            damage(kind, 1, 0, Long.BYTES, (byte) 0, reader -> reader.endSlot(0));
        }
    }

    public void testASlotOutsideTheColumnIsCorrupt() throws IOException {
        for (Kind kind : kinds()) {
            damage(kind, 1, 0, Long.BYTES, (byte) 0x7F, reader -> reader.firstSlot(1));
            damage(kind, 1, 0, Long.BYTES, (byte) 0xFF, reader -> reader.firstSlot(1));
        }
    }

    public void testAFirstEntryThatDoesNotStartAtTheFirstSlotIsCorrupt() throws IOException {
        for (Kind kind : kinds()) {
            damage(kind, 0, 0, Long.BYTES, (byte) 1, reader -> reader.firstSlot(0));
        }
    }

    public void testANegativeDocumentIsCorrupt() throws IOException {
        for (Kind kind : kinds()) {
            damage(kind, 1, SlotDirectoryReader.DOC_FIELD, Integer.BYTES, (byte) 0xFF, reader -> reader.firstDoc(1));
        }
    }

    public void testAnEntryOutsideTheDirectoryIsCorrupt() throws IOException {
        for (Kind kind : kinds()) {
            damage(kind, 1, 0, 0, (byte) 0, reader -> reader.firstSlot(ENTRIES));
            damage(kind, 1, 0, 0, (byte) 0, reader -> reader.firstDoc(-1));
        }
    }

    public void testAnIntactDirectoryIsReadBack() throws IOException {
        for (Kind kind : kinds()) {
            damage(kind, 1, 0, 0, (byte) 0, null);
        }
    }

    /**
     * Writes a region of {@link #ENTRIES} entries, one slot each, fills {@code length} bytes at {@code field} of entry
     * {@code entry} with {@code fill}, and runs {@code use} on a reader over the result, which has to find it corrupt. With no
     * {@code use}, the directory is read back and has to be intact.
     */
    private void damage(Kind kind, int entry, int field, int length, byte fill, CheckedConsumer<PlainSkipKind.Reader, IOException> use)
        throws IOException {
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper;
            try (
                PlainSkipKind.Writer writer = kind.kind().newWriter(directory, IOContext.DEFAULT, "region", ENTRIES);
                IndexOutput out = directory.createOutput(SKIP_FILE, IOContext.DEFAULT)
            ) {
                for (int slot = 0; slot < ENTRIES; slot++) {
                    final int rank = kind.ascending() ? slot : ENTRIES - slot;
                    writer.add(slot, slot, slot, new BytesRef(String.format(Locale.ROOT, "value-%04d", rank)), false);
                }
                skipper = writer.finish(out, true);
            }
            assertNotNull(kind.name(), skipper);
            final byte[] file;
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                file = new byte[(int) in.length()];
                in.readBytes(file, 0, file.length);
            }
            final int at = (int) skipper.dataOffset() + kind.headerBytes() + entry * kind.entryBytes() + field;
            Arrays.fill(file, at, at + length, fill);
            try (IndexOutput out = directory.createOutput("damaged", IOContext.DEFAULT)) {
                out.writeBytes(file, file.length);
            }
            try (IndexInput in = directory.openInput("damaged", IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = kind.kind().newReader(skipper, ENTRIES, in);
                assertEquals(kind.name(), ENTRIES, reader.entryCount());
                if (use == null) {
                    for (int e = 0; e < ENTRIES; e++) {
                        assertEquals(kind.name(), e, reader.firstSlot(e));
                        assertEquals(kind.name(), e, reader.firstDoc(e));
                        assertEquals(kind.name(), e, reader.entryOf(e));
                    }
                } else {
                    expectThrows(CorruptIndexException.class, kind.name(), () -> use.accept(reader));
                }
            }
        }
    }
}
