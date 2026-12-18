/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.FilterIndexOutput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * What the writers of the plain skip regions do with the files they stage, and the order of the slots they accept. Each
 * writer is run with values that give it a region: ascending ones for the separators and descending ones for the others.
 */
public class PlainSkipWritersStagingTests extends ESTestCase {

    private static final String SKIP_FILE = "skip";
    private static final int CHUNKS = 40_000;

    private record Kind(String name, PlainSkipKind kind, boolean ascending) {}

    private static List<Kind> kinds() {
        return List.of(
            new Kind("separators", SortedSeparatorsSkip.INSTANCE, true),
            new Kind("filters", BloomSkip.forWriting(10), false),
            new Kind("bounds", ChunkRangeSkip.forWriting(ChunkRangeOptions.DEFAULT_BOUND_BYTES), false)
        );
    }

    public void testNoStagedFileOutlivesAWriterThatIsClosedUnfinished() throws IOException {
        for (Kind kind : kinds()) {
            try (Directory directory = newDirectory()) {
                final PlainSkipKind.Writer writer = kind.kind().newWriter(directory, IOContext.DEFAULT, "unfinished", CHUNKS);
                fill(writer, kind, CHUNKS / 2);
                writer.close();
                assertEquals(kind.name(), Set.of(), files(directory));
            }
        }
    }

    public void testASlotOutOfSequenceIsRejectedAndLeavesNoFile() throws IOException {
        for (Kind kind : kinds()) {
            try (Directory directory = newDirectory()) {
                try (PlainSkipKind.Writer writer = kind.kind().newWriter(directory, IOContext.DEFAULT, "sequence", 4)) {
                    writer.add(0, 0, 0, value(kind, 0), false);
                    expectThrows(IllegalStateException.class, kind.name(), () -> writer.add(2, 2, 0, value(kind, 2), false));
                }
                try (PlainSkipKind.Writer writer = kind.kind().newWriter(directory, IOContext.DEFAULT, "chunks", 4)) {
                    writer.add(0, 0, 3, value(kind, 0), false);
                    expectThrows(IllegalStateException.class, kind.name(), () -> writer.add(1, 1, 2, value(kind, 1), false));
                }
                assertEquals(kind.name(), Set.of(), files(directory));
            }
        }
    }

    public void testAWriterThatLacksSlotsRefusesToFinishAndLeavesNoFile() throws IOException {
        for (Kind kind : kinds()) {
            try (Directory directory = newDirectory()) {
                try (
                    PlainSkipKind.Writer writer = kind.kind().newWriter(directory, IOContext.DEFAULT, "short", 4);
                    IndexOutput skipIndex = directory.createOutput(SKIP_FILE, IOContext.DEFAULT)
                ) {
                    writer.add(0, 0, 0, value(kind, 0), false);
                    expectThrows(IllegalStateException.class, kind.name(), () -> writer.finish(skipIndex));
                }
                assertEquals(kind.name(), Set.of(SKIP_FILE), files(directory));
            }
        }
    }

    public void testAFailedTemporaryOutputLeavesNoFileBehind() throws IOException {
        for (Kind kind : kinds()) {
            try (Directory directory = newDirectory()) {
                final Directory failing = new FilterDirectory(directory) {
                    private int created;

                    @Override
                    public IndexOutput createTempOutput(String prefix, String suffix, IOContext context) throws IOException {
                        if (++created == 2) {
                            throw new IOException("injected");
                        }
                        return super.createTempOutput(prefix, suffix, context);
                    }
                };
                expectThrows(IOException.class, kind.name(), () -> {
                    try (PlainSkipKind.Writer writer = kind.kind().newWriter(failing, IOContext.DEFAULT, "failing", CHUNKS)) {
                        fill(writer, kind, CHUNKS);
                    }
                });
                assertEquals(kind.name(), Set.of(), files(directory));
            }
        }
    }

    public void testAFailedCopyToTheSkipIndexLeavesNoStagedFile() throws IOException {
        for (Kind kind : kinds()) {
            try (Directory directory = newDirectory()) {
                final PlainSkipKind.Writer writer = kind.kind().newWriter(directory, IOContext.DEFAULT, "copy", CHUNKS);
                fill(writer, kind, CHUNKS);
                try (
                    IndexOutput skipIndex = new FilterIndexOutput(
                        "failing",
                        SKIP_FILE,
                        directory.createOutput(SKIP_FILE, IOContext.DEFAULT)
                    ) {
                        @Override
                        public void copyBytes(DataInput input, long numBytes) throws IOException {
                            throw new IOException("injected");
                        }
                    }
                ) {
                    expectThrows(IOException.class, kind.name(), () -> writer.finish(skipIndex));
                }
                assertEquals(kind.name(), Set.of(SKIP_FILE), files(directory));
            }
        }
    }

    public void testASuccessfulFinishLeavesOnlyTheSkipIndex() throws IOException {
        for (Kind kind : kinds()) {
            try (Directory directory = newDirectory()) {
                try (
                    PlainSkipKind.Writer writer = kind.kind().newWriter(directory, IOContext.DEFAULT, "done", CHUNKS);
                    IndexOutput skipIndex = directory.createOutput(SKIP_FILE, IOContext.DEFAULT)
                ) {
                    fill(writer, kind, CHUNKS);
                    assertNotNull(kind.name(), writer.finish(skipIndex));
                }
                assertEquals(kind.name(), Set.of(SKIP_FILE), files(directory));
            }
        }
    }

    private static void fill(PlainSkipKind.Writer writer, Kind kind, int chunks) throws IOException {
        for (int chunk = 0; chunk < chunks; chunk++) {
            writer.add(chunk, chunk, chunk, value(kind, chunk), false);
        }
    }

    private static BytesRef value(Kind kind, int rank) {
        return new BytesRef(String.format(Locale.ROOT, "value-%08d", kind.ascending() ? rank : CHUNKS - rank));
    }

    /** The files of a test directory, without the extra files that the Lucene test file system adds at random. */
    private static Set<String> files(Directory directory) throws IOException {
        final Set<String> files = new HashSet<>(Arrays.asList(directory.listAll()));
        files.removeIf(name -> name.startsWith("extra"));
        return files;
    }
}
