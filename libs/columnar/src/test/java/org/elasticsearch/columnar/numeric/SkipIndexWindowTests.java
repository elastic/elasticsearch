/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.numeric;

import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.elasticsearch.columnar.substrate.BlockWindows;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.IntPredicate;

/**
 * The skip index of a column written in document order follows its block windows: a window is covered either by
 * intervals that each stay in one slice of it, or by a single interval.
 */
public class SkipIndexWindowTests extends ESTestCase {

    public void testIntervalsFollowWindows() throws IOException {
        final int windowSize = 1 << randomIntBetween(4, 14);
        final int numWindows = randomIntBetween(1, 40);
        final int maxDoc = numWindows * windowSize - randomIntBetween(0, windowSize - 1);
        final long[][] values = new long[maxDoc][];
        long constant = randomLong();
        for (int window = 0; window < numWindows; window++) {
            final int start = window * windowSize;
            final int end = Math.min(maxDoc, start + windowSize);
            final int kind = randomIntBetween(0, 4);
            if (kind == 4 && randomBoolean()) {
                constant = randomLong();
            }
            for (int doc = start; doc < end; doc++) {
                values[doc] = switch (kind) {
                    case 0 -> null;
                    case 1 -> rarely() ? randomValues() : null;
                    case 2 -> randomBoolean() ? randomValues() : null;
                    case 3 -> randomValues();
                    case 4 -> new long[] { constant };
                    default -> throw new AssertionError();
                };
            }
        }

        withSkipper(values, windowSize, skipper -> assertIntervalsFollowWindows(skipper, doc -> values[doc] != null, maxDoc, windowSize));
        withSkipper(values, windowSize, skipper -> assertBounds(skipper, values));
    }

    public void testADenseConstantColumnIsOneInterval() throws IOException {
        final int windowSize = 1 << randomIntBetween(12, 16);
        // Its last window is full, or holds at least half an interval.
        final int maxDoc = between(1, 4) * windowSize - between(0, windowSize - MultiLevelSkipIndexCodec.INTERVAL_SIZE / 2);
        final long[][] values = new long[maxDoc][];
        Arrays.fill(values, new long[] { randomLong() });
        withSkipper(values, windowSize, skipper -> {
            skipper.advance(0);
            assertEquals(0, skipper.minDocID(0));
            assertEquals(maxDoc - 1, skipper.maxDocID(0));
        });
    }

    /** Writes the skip index of {@code values} on windows of {@code windowSize} documents, and reads it back. */
    private void withSkipper(long[][] values, int windowSize, CheckedConsumer<DocValuesSkipper, IOException> check) throws IOException {
        try (Directory dir = newDirectory()) {
            final SkipIndexCodec codec = SkipIndexCodec.forId(SkipIndexCodec.MULTI_LEVEL_ID);
            final SkipIndexCodec.Writer writer = codec.writer(BlockWindows.of(windowSize));
            for (int doc = 0; doc < values.length; doc++) {
                if (values[doc] != null) {
                    writer.startDoc(doc, values[doc].length);
                    for (long value : values[doc]) {
                        writer.add(value);
                    }
                }
            }
            final NumericColumnMetadata.Skipper meta;
            try (IndexOutput out = dir.createOutput("skip", IOContext.DEFAULT)) {
                meta = writer.finish(out);
            }
            try (IndexInput in = dir.openInput("skip", IOContext.DEFAULT)) {
                check.accept(codec.reader(meta, in));
            }
        }
    }

    private static long[] randomValues() {
        final long[] values = new long[randomBoolean() ? 1 : randomIntBetween(1, 3)];
        for (int i = 0; i < values.length; i++) {
            values[i] = randomLongBetween(-1000, 1000);
        }
        return values;
    }

    /** Each interval's value bounds are those of the documents it holds. */
    private static void assertBounds(DocValuesSkipper skipper, long[][] values) throws IOException {
        skipper.advance(0);
        while (skipper.minDocID(0) != DocIdSetIterator.NO_MORE_DOCS) {
            long minValue = Long.MAX_VALUE;
            long maxValue = Long.MIN_VALUE;
            for (int doc = skipper.minDocID(0); doc <= skipper.maxDocID(0); doc++) {
                if (values[doc] != null) {
                    for (long value : values[doc]) {
                        minValue = Math.min(minValue, value);
                        maxValue = Math.max(maxValue, value);
                    }
                }
            }
            assertEquals(minValue, skipper.minValue(0));
            assertEquals(maxValue, skipper.maxValue(0));
            skipper.advance(skipper.maxDocID(0) + 1);
        }
    }

    /**
     * Asserts that the level-0 intervals of {@code skipper} hold every document with values once, and follow block windows
     * of {@code windowSize} documents: a window is covered by a single interval, or by intervals that each stay in one slice
     * of {@link MultiLevelSkipIndexCodec#INTERVAL_SIZE} doc ids.
     */
    public static void assertIntervalsFollowWindows(DocValuesSkipper skipper, IntPredicate hasValue, int maxDoc, int windowSize)
        throws IOException {
        final int sliceSize = Math.min(windowSize, MultiLevelSkipIndexCodec.INTERVAL_SIZE);
        final int[] intervalOf = new int[maxDoc];
        final List<int[]> intervals = new ArrayList<>();
        int covered = 0;
        skipper.advance(0);
        while (skipper.minDocID(0) != DocIdSetIterator.NO_MORE_DOCS) {
            final int min = skipper.minDocID(0);
            final int max = skipper.maxDocID(0);
            int docCount = 0;
            for (int doc = min; doc <= max; doc++) {
                if (hasValue.test(doc)) {
                    intervalOf[doc] = intervals.size();
                    docCount++;
                }
            }
            assertEquals(docCount, skipper.docCount(0));
            covered += docCount;
            intervals.add(new int[] { min, max });
            skipper.advance(max + 1);
        }

        int withValues = 0;
        for (int windowStart = 0; windowStart < maxDoc; windowStart += windowSize) {
            final Set<Integer> covering = new HashSet<>();
            for (int doc = windowStart; doc < Math.min(maxDoc, windowStart + windowSize); doc++) {
                if (hasValue.test(doc)) {
                    covering.add(intervalOf[doc]);
                    withValues++;
                }
            }
            if (covering.size() > 1) {
                for (int interval : covering) {
                    final int[] bounds = intervals.get(interval);
                    assertEquals(
                        "interval [" + bounds[0] + ", " + bounds[1] + "] shares the window at " + windowStart + " but leaves its slice",
                        bounds[0] / sliceSize,
                        bounds[1] / sliceSize
                    );
                }
            }
        }
        assertEquals(withValues, covered);
    }
}
