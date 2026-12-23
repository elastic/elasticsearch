/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.hasItem;

/**
 * Where a plain column ends its chunks relative to the block windows: at the start of each window once the chunk is at
 * least half full, so windows of small columns share a chunk.
 */
public class PlainBlockWindowTests extends ColumnarStringTestCase {

    private static final int NO_VALUE_CAP = Integer.MAX_VALUE;

    private int blockWindowSize = 64;

    @Override
    protected int blockWindowSize() {
        return blockWindowSize;
    }

    public void testEachWindowOfADenseColumnStartsAChunk() throws IOException {
        // 64 values of 8 bytes fill 512 of a 600 byte chunk: past half, so every window closes the one before it.
        final int windows = 20;
        final BytesRef[][] docSlots = ascending(windows * blockWindowSize, 1, 8);
        final List<PlainSkipFixture.Parsed> parsed = chunks(docSlots, 600);
        assertEquals(windows, parsed.size());
        for (int chunk = 0; chunk < windows; chunk++) {
            assertEquals(chunk * blockWindowSize, parsed.get(chunk).firstDoc());
        }
    }

    public void testAWindowLargerThanAChunkIsSplitAndTheNextWindowStartsAChunk() throws IOException {
        // 64 values of 50 bytes are 3,200 bytes a window: chunks of 1,200, 1,200 and 800, the last past half.
        final int windows = 10;
        final BytesRef[][] docSlots = ascending(windows * blockWindowSize, 1, 50);
        final List<PlainSkipFixture.Parsed> parsed = chunks(docSlots, 1200);
        assertEquals(3 * windows, parsed.size());
        final Set<Integer> firstDocs = new TreeSet<>();
        for (PlainSkipFixture.Parsed entry : parsed) {
            firstDocs.add(entry.firstDoc());
        }
        for (int window = 0; window < windows; window++) {
            assertThat(firstDocs, hasItem(window * blockWindowSize));
        }
    }

    public void testWindowsOfASparseColumnShareAChunk() throws IOException {
        // A value every 16th document: 32 bytes a window, so ten windows pass half of a 600 byte chunk.
        final BytesRef[][] docSlots = ascending(40 * blockWindowSize, 16, 8);
        final List<PlainSkipFixture.Parsed> parsed = chunks(docSlots, 600);
        assertEquals(4, parsed.size());
        for (int chunk = 0; chunk < parsed.size(); chunk++) {
            assertEquals(chunk * 10 * blockWindowSize, parsed.get(chunk).firstDoc());
        }
    }

    public void testQueriesMatchAScanWhateverTheWindow() throws IOException {
        blockWindowSize = 1 << between(0, 10);
        final BytesRef[][] docSlots = randomDocSlots(between(1, 3000), between(1, 3), randomBoolean(), randomBoolean());
        final List<BytesRef> values = new ArrayList<>();
        for (BytesRef[] slots : docSlots) {
            if (slots != null) {
                for (BytesRef slot : slots) {
                    if (slot != null) {
                        values.add(slot);
                    }
                }
            }
        }
        final BytesRef[] pool = values.isEmpty() ? new BytesRef[] { new BytesRef("absent") } : values.toArray(new BytesRef[0]);
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(
            128,
            between(16, 4096),
            randomFrom(64, 128, 1024, NO_VALUE_CAP)
        );
        withColumn(
            docSlots,
            PlainStringColumnSkipperTests.plain(randomBoolean(), sizes),
            (metadata, reader) -> StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 50)
        );
    }

    /**
     * An entry of the skip region that spans windows starts its first window: no value of that window is in the entry
     * before. Both kinds are checked: separators for ascending values, filters otherwise.
     */
    public void testSkipEntriesThatSpanWindowsStartOne() throws IOException {
        blockWindowSize = 1 << between(2, 8);
        final boolean ascending = randomBoolean();
        final BytesRef[][] docSlots = new BytesRef[between(2, 60) * blockWindowSize][];
        long numValues = 0;
        for (int start = 0; start < docSlots.length; start += blockWindowSize) {
            // Empty, sparse, half full or dense; the first window holds values so the column has some.
            final int every = start == 0 ? 1 : randomFrom(0, between(blockWindowSize / 4 + 1, blockWindowSize), between(1, 4), 1);
            final int length = between(1, 60);
            for (int doc = start; every > 0 && doc < start + blockWindowSize; doc += every) {
                final String value = ascending
                    ? String.format(Locale.ROOT, "v-%08d", doc) + "x".repeat(length)
                    : randomAlphaOfLength(length);
                docSlots[doc] = new BytesRef[] { new BytesRef(value) };
                numValues++;
            }
        }
        final long slots = numValues;
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, between(64, 2048), NO_VALUE_CAP);
        withColumnAndSkipIndex(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader, skip) -> {
            final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
            if (skipper == null) {
                return; // a single chunk, so no entries
            }
            final PlainSkipKind.Reader entries = PlainSkipKind.forId(skipper.kind()).newReader(skipper, slots, skip);
            for (int entry = 0; entry < entries.entryCount(); entry++) {
                final int firstDoc = entries.firstDoc(entry);
                final int end = entry + 1 < entries.entryCount() ? entries.firstDoc(entry + 1) : docSlots.length;
                int lastDoc = firstDoc;
                for (int doc = firstDoc; doc < end; doc++) {
                    lastDoc = docSlots[doc] == null ? lastDoc : doc;
                }
                if (lastDoc / blockWindowSize != firstDoc / blockWindowSize) {
                    for (int doc = firstDoc / blockWindowSize * blockWindowSize; doc < firstDoc; doc++) {
                        assertNull("entry " + entry + " spans windows but doc " + doc + " of its first is before it", docSlots[doc]);
                    }
                }
            }
        });
    }

    /** The entries of the skip region, one per chunk, of a plain column written with chunks of {@code chunkBytes}. */
    private List<PlainSkipFixture.Parsed> chunks(BytesRef[][] docSlots, int chunkBytes) throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, chunkBytes, NO_VALUE_CAP);
        final List<PlainSkipFixture.Parsed> parsed = new ArrayList<>();
        withColumnAndSkipIndex(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader, skip) -> {
            final StringColumnMetadata.Plain plain = (StringColumnMetadata.Plain) metadata;
            assertNotNull("ascending values write a skip region", plain.skipper());
            parsed.addAll(PlainSkipFixture.parse(skip, plain.skipper()));
        });
        return parsed;
    }

    /** Ascending values of {@code length} bytes, one in every {@code every}th document. */
    private static BytesRef[][] ascending(int numDocs, int every, int length) {
        final BytesRef[][] docSlots = new BytesRef[numDocs][];
        for (int doc = 0; doc < numDocs; doc += every) {
            final StringBuilder builder = new StringBuilder(String.format(Locale.ROOT, "v-%05d", doc));
            while (builder.length() < length) {
                builder.append('x');
            }
            docSlots[doc] = new BytesRef[] { new BytesRef(builder.toString()) };
        }
        return docSlots;
    }
}
