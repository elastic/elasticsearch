/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.substrate;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

/** How a stream written in document order ends its chunks on {@link BlockWindows}. */
public class ChunkedBytesWindowTests extends ESTestCase {

    private static final byte[] VALUE = new byte[10];

    /** Windows of four 10-byte documents in 100-byte chunks: a chunk closes at the first window start past half full. */
    public void testAChunkEndsAtAWindowStartOnceHalfFull() throws IOException {
        withWriter(BlockWindows.of(4), writer -> {
            for (int doc = 0; doc < 64; doc++) {
                writer.startDoc(doc);
                writer.fit(VALUE.length);
                assertEquals("document " + doc, doc / 8, writer.chunkBeingFilled());
                writer.append(VALUE, 0, VALUE.length);
            }
        });
    }

    /** A window larger than a chunk is split inside it, and the next window still starts a chunk. */
    public void testAWindowLargerThanAChunkStartsTheNext() throws IOException {
        withWriter(BlockWindows.of(16), writer -> {
            for (int doc = 0; doc < 64; doc++) {
                writer.startDoc(doc);
                writer.fit(VALUE.length);
                final int window = doc / 16;
                final int inWindow = doc % 16;
                assertEquals("document " + doc, window * 2 + inWindow / 10, writer.chunkBeingFilled());
                writer.append(VALUE, 0, VALUE.length);
            }
        });
    }

    /**
     * Windows of sixteen 7-byte documents in 100-byte chunks: each window closes a chunk after 14 documents and leaves
     * 14 bytes open, which the next window start still closes because the window closed a chunk.
     */
    public void testAWindowThatClosedAChunkStartsTheNextEvenWithLittleLeft() throws IOException {
        final byte[] value = new byte[7];
        withWriter(BlockWindows.of(16), writer -> {
            for (int doc = 0; doc < 64; doc++) {
                writer.startDoc(doc);
                writer.fit(value.length);
                assertEquals("document " + doc, doc / 16 * 2 + (doc % 16 >= 14 ? 1 : 0), writer.chunkBeingFilled());
                writer.append(value, 0, value.length);
            }
        });
    }

    /**
     * A stream that appends groups of three documents, and closes chunks only between groups, cuts for a new window at
     * the start of the group holding it, so every other group starts a chunk.
     */
    public void testTheCutWaitsForTheNextBoundary() throws IOException {
        withWriter(BlockWindows.of(4), writer -> {
            for (int group = 0; group < 20; group++) {
                for (int doc = group * 3; doc < group * 3 + 3; doc++) {
                    writer.startDoc(doc);
                }
                writer.boundary(3);
                assertEquals("group " + group, group / 2, writer.chunkBeingFilled());
                for (int i = 0; i < 3; i++) {
                    writer.append(VALUE, 0, VALUE.length);
                }
            }
        });
    }

    public void testBytesInANewWindowNeedACutPointFirst() throws IOException {
        withWriter(BlockWindows.of(4), writer -> {
            writer.startDoc(0);
            writer.fit(VALUE.length);
            writer.append(VALUE, 0, VALUE.length);
            writer.startDoc(4);
            expectThrows(AssertionError.class, () -> writer.append(VALUE, 0, VALUE.length));
        });
    }

    public void testAStreamNotInDocumentOrderHasNoDocuments() throws IOException {
        withWriter(BlockWindows.NONE, writer -> expectThrows(AssertionError.class, () -> writer.startDoc(0)));
    }

    private void withWriter(BlockWindows windows, CheckedConsumer<ChunkedBytesWriter, IOException> body) throws IOException {
        try (
            Directory dir = newDirectory();
            IndexOutput out = dir.createOutput("chunks.bin", IOContext.DEFAULT);
            IndexOutput nav = dir.createOutput("chunks.nav", IOContext.DEFAULT)
        ) {
            body.accept(new ChunkedBytesWriter(ChunkCodec.IDENTITY, ChunkBounds.ofBytes(100), windows, out, nav));
        }
    }
}
