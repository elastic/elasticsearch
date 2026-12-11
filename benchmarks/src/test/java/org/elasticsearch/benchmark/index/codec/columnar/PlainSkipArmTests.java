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
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.greaterThan;

public class PlainSkipArmTests extends ESTestCase {

    private static final int SEGMENTS = 4;

    /** Enough for every segment to hold more than one sorted batch, as a sorted segment records no verdict. */
    private static final int DOCS = SEGMENTS * 20_000;

    public void testTheArmsReachTheStepTheyName() throws IOException {
        final PlainSkipValues data = randomFrom(PlainSkipValues.values());
        final BytesRef[] values = data.generate(DOCS, randomLong());
        final long none = flushedSkipBytes(values, PlainSkipArm.OFF);
        assertEquals(data.toString(), flushedSkipBytes(values, PlainSkipArm.COLLECT), flushedSkipBytes(values, PlainSkipArm.REJECT));
        assertThat(
            data.toString(),
            flushedSkipBytes(values, PlainSkipArm.KEEP),
            greaterThan(flushedSkipBytes(values, PlainSkipArm.REJECT))
        );
        assertThat(data.toString(), flushedSkipBytes(values, PlainSkipArm.KEEP), greaterThan(none));
    }

    public void testOnlyTheInputsOfTheInheritingArmMakeAMergeSkipTheBounds() throws IOException {
        final BytesRef[] values = randomFrom(PlainSkipValues.values()).generate(DOCS, randomLong());
        final long collected = mergedSkipBytes(values, PlainSkipArm.KEEP);
        final long inherited;
        try (Directory directory = new ByteBuffersDirectory()) {
            PlainSkipChunks.SMALL_32K_128.writeSegments(directory, values, SEGMENTS, PlainSkipArm.INHERIT.inputSkip());
            PlainSkipChunks.SMALL_32K_128.merge(directory, PlainSkipArm.KEEP.skip());
            inherited = PlainSkipChunks.skipBytes(directory);
        }
        assertThat(collected, greaterThan(inherited));
    }

    private static long flushedSkipBytes(BytesRef[] values, PlainSkipArm arm) throws IOException {
        try (Directory directory = new ByteBuffersDirectory()) {
            PlainSkipChunks.SMALL_32K_128.write(directory, values, arm.skip());
            return PlainSkipChunks.skipBytes(directory);
        }
    }

    private static long mergedSkipBytes(BytesRef[] values, PlainSkipArm arm) throws IOException {
        try (Directory directory = new ByteBuffersDirectory()) {
            PlainSkipChunks.SMALL_32K_128.writeSegments(directory, values, SEGMENTS, arm.inputSkip());
            PlainSkipChunks.SMALL_32K_128.merge(directory, arm.skip());
            return PlainSkipChunks.skipBytes(directory);
        }
    }
}
