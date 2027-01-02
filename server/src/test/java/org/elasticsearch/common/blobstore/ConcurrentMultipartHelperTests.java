/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.blobstore;

import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class ConcurrentMultipartHelperTests extends ESTestCase {

    public void testAllPartsExecutedWhenExecutorRejects() throws IOException {
        final long partSize = 10L;
        final int nbParts = randomIntBetween(2, 10);
        final long blobSize = partSize * nbParts;
        final AtomicInteger partsExecuted = new AtomicInteger(0);

        ConcurrentMultipartHelper.runConcurrentParts(
            blobSize,
            partSize,
            command -> { throw new RejectedExecutionException("executor is full"); },
            (partNum, offset, size, lastPart) -> partsExecuted.incrementAndGet()
        );

        assertEquals(nbParts, partsExecuted.get());
    }

    public void testPartSizeIsPreferredSizeWhenBlobFitsInMaxParts() {
        final int maxParts = randomIntBetween(1, 10_000);
        final long preferredPartSize = randomLongBetween(1, 1L << 30);
        final long blobSize = randomLongBetween(0, preferredPartSize * maxParts);

        assertEquals(preferredPartSize, ConcurrentMultipartHelper.partSize(blobSize, preferredPartSize, maxParts));
    }

    public void testPartSizeGrowsWhenBlobDoesNotFitInMaxParts() {
        final int maxParts = randomIntBetween(1, 10_000);
        final long preferredPartSize = randomLongBetween(1, 1L << 30);
        final long blobSize = randomLongBetween(preferredPartSize * maxParts + 1, preferredPartSize * maxParts * 100);

        final long partSize = ConcurrentMultipartHelper.partSize(blobSize, preferredPartSize, maxParts);
        assertThat(partSize, greaterThan(preferredPartSize));
        // the blob fits in the largest number of parts
        assertThat(ConcurrentMultipartHelper.numberOfParts(blobSize, partSize), lessThanOrEqualTo(maxParts));
        // parts that are one byte smaller would be too many, so this is the smallest part size that fits
        assertThat(ConcurrentMultipartHelper.numberOfParts(blobSize, partSize - 1), greaterThan(maxParts));
    }

    public void testPartSizeAtTheLargestNumberOfParts() {
        final int maxParts = randomIntBetween(1, 10_000);
        final long preferredPartSize = randomLongBetween(1, 1L << 30);

        // exactly the largest number of parts of the preferred size
        assertEquals(preferredPartSize, ConcurrentMultipartHelper.partSize(preferredPartSize * maxParts, preferredPartSize, maxParts));
        // one byte more does not fit
        assertEquals(
            preferredPartSize + 1,
            ConcurrentMultipartHelper.partSize(preferredPartSize * maxParts + 1, preferredPartSize, maxParts)
        );
    }

    public void testPartSizeDoesNotOverflowForTheLargestBlobSize() {
        final long preferredPartSize = randomLongBetween(1, 1L << 30);

        assertEquals(Long.MAX_VALUE, ConcurrentMultipartHelper.partSize(Long.MAX_VALUE, preferredPartSize, 1));
        // Long.MAX_VALUE is not a multiple of 10,000 so the division is rounded up
        assertEquals(Long.MAX_VALUE / 10_000 + 1, ConcurrentMultipartHelper.partSize(Long.MAX_VALUE, preferredPartSize, 10_000));
    }

    public void testPartSizeRejectsInvalidPreferredPartSize() {
        // zero is tested explicitly: it is the boundary and a random long would never pick it
        for (long invalidPartSize : new long[] { 0, -1, randomLongBetween(Long.MIN_VALUE, -1) }) {
            assertEquals(
                "Part size must be greater than zero",
                expectThrows(
                    IllegalArgumentException.class,
                    () -> ConcurrentMultipartHelper.partSize(randomNonNegativeLong(), invalidPartSize, 10_000)
                ).getMessage()
            );
        }
    }

    public void testPartSizeRejectsInvalidMaxParts() {
        for (int invalidMaxParts : new int[] { 0, -1, randomIntBetween(Integer.MIN_VALUE, -1) }) {
            assertEquals(
                "Maximum number of parts must be greater than zero",
                expectThrows(
                    IllegalArgumentException.class,
                    () -> ConcurrentMultipartHelper.partSize(randomNonNegativeLong(), randomLongBetween(1, Long.MAX_VALUE), invalidMaxParts)
                ).getMessage()
            );
        }
    }
}
