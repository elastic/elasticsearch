/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.string.ChunkRangeOptions;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.greaterThan;

public class PlainSkipChunksTests extends ESTestCase {

    private static final int SEGMENTS = 4;

    private static final int DOCS = SEGMENTS * 20_000;

    public void testAFlushWritesBoundsOnlyWhenAsked() throws IOException {
        final PlainSkipValues data = randomFrom(PlainSkipValues.values());
        final BytesRef[] values = data.generate(DOCS, randomLong());
        assertThat(data.toString(), flushedSkipBytes(values, true), greaterThan(flushedSkipBytes(values, false)));
    }

    public void testAMergeWritesBoundsOnlyWhenAskedAndItsInputsHoldNone() throws IOException {
        final BytesRef[] values = randomFrom(PlainSkipValues.values()).generate(DOCS, randomLong());
        assertThat(mergedSkipBytes(values, true), greaterThan(mergedSkipBytes(values, false)));
    }

    private static long flushedSkipBytes(BytesRef[] values, boolean bounds) throws IOException {
        try (Directory directory = new ByteBuffersDirectory()) {
            PlainSkipChunks.SMALL_32K_128.write(directory, values, ChunkRangeOptions.of(bounds));
            return PlainSkipChunks.skipBytes(directory);
        }
    }

    private static long mergedSkipBytes(BytesRef[] values, boolean bounds) throws IOException {
        try (Directory directory = new ByteBuffersDirectory()) {
            PlainSkipChunks.SMALL_32K_128.writeSegments(directory, values, SEGMENTS, ChunkRangeOptions.of(false));
            PlainSkipChunks.SMALL_32K_128.merge(directory, ChunkRangeOptions.of(bounds));
            return PlainSkipChunks.skipBytes(directory);
        }
    }
}
