/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.cache.WarmingTargets.WarmingTarget;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class WarmingTargetsTests extends ESTestCase {

    public void testSetEndOffsetKeepsTheFurthestEndOffsetOfCommitsSharingABlob() {
        final var blob = randomBlob(1);
        final var endOffsets = randomList(2, 10, () -> randomLongBetween(1, 1_000_000));
        final var warmingTargets = new WarmingTargets();

        endOffsets.forEach(endOffset -> warmingTargets.setEndOffset(blob, endOffset));

        // the size and the timestamp are still unknown, because setEndOffset only knows how far to warm
        assertThat(toMap(warmingTargets), equalTo(Map.of(blob, WarmingTarget.withUnknownTimestamp(Collections.max(endOffsets), 0L))));
    }

    public void testSetBlobSizeKeepsTheEndOffsetAndTheTimestampOfTheExistingTarget() {
        final var blob = randomBlob(1);
        final var endOffset = randomLongBetween(1, 1_000);
        final var timestampMillis = randomKnownTimestamp();
        final var blobSize = randomLongBetween(1_000, 2_000);
        final var warmingTargets = new WarmingTargets();
        warmingTargets.add(blob, WarmingTarget.withUnknownBlobSize(endOffset, timestampMillis));

        warmingTargets.setBlobSize(blob, blobSize);

        assertThat(toMap(warmingTargets), equalTo(Map.of(blob, new WarmingTarget(endOffset, blobSize, timestampMillis))));
    }

    public void testSetEndOffsetKeepsTheBlobSizeAndTheTimestampOfTheExistingTarget() {
        final var blob = randomBlob(1);
        final var endOffset = randomLongBetween(1, 1_000);
        // a blob is always at least as large as the part of it that is warmed
        final var blobSize = randomLongBetween(2_000, 3_000);
        final var timestampMillis = randomKnownTimestamp();
        final var warmingTargets = new WarmingTargets();
        warmingTargets.add(blob, new WarmingTarget(endOffset, blobSize, timestampMillis));

        // a commit that ends further in the blob moves the end offset, and only the end offset
        final var furtherEndOffset = endOffset + randomLongBetween(1, 1_000);
        warmingTargets.setEndOffset(blob, furtherEndOffset);
        assertThat(toMap(warmingTargets), equalTo(Map.of(blob, new WarmingTarget(furtherEndOffset, blobSize, timestampMillis))));

        // a commit that ends earlier in the blob changes nothing
        warmingTargets.setEndOffset(blob, randomLongBetween(1, furtherEndOffset));
        assertThat(toMap(warmingTargets), equalTo(Map.of(blob, new WarmingTarget(furtherEndOffset, blobSize, timestampMillis))));
    }

    public void testBlobSizesAreKnownOnlyOnceTheSizeOfEveryBlobIsSet() {
        final var first = randomBlob(1);
        final var second = randomBlob(2);
        final var warmingTargets = new WarmingTargets();
        warmingTargets.setEndOffset(first, randomLongBetween(1, 1_000));
        warmingTargets.setEndOffset(second, randomLongBetween(1, 1_000));
        assertThat(warmingTargets.allBlobSizesKnown(), is(false));

        warmingTargets.setBlobSize(first, randomLongBetween(1_000, 2_000));
        assertThat(warmingTargets.allBlobSizesKnown(), is(false));

        warmingTargets.setBlobSize(second, randomLongBetween(1_000, 2_000));
        assertThat(warmingTargets.allBlobSizesKnown(), is(true));
    }

    public void testAddKeepsTheFurthestEndOffsetTheLargerSizeAndTheMostRecentTimestamp() {
        final var blob = randomBlob(1);
        final var first = new WarmingTarget(randomLongBetween(1, 1_000), randomLongBetween(1, 1_000), randomKnownTimestamp());
        final var second = new WarmingTarget(randomLongBetween(1, 1_000), randomLongBetween(1, 1_000), randomKnownTimestamp());
        final var warmingTargets = new WarmingTargets();

        addInRandomOrder(warmingTargets, blob, first, second);

        final var expected = new WarmingTarget(
            Math.max(first.endOffset(), second.endOffset()),
            Math.max(first.blobSize(), second.blobSize()),
            Math.max(first.timestampMillis(), second.timestampMillis())
        );
        assertThat(toMap(warmingTargets), equalTo(Map.of(blob, expected)));
    }

    public void testAddKeepsAKnownTimestampOverAnUnknownOne() {
        final var blob = randomBlob(1);
        final var timestampMillis = randomKnownTimestamp();
        final var withTimestamp = new WarmingTarget(randomLongBetween(1, 1_000), randomLongBetween(1, 1_000), timestampMillis);
        final var withoutTimestamp = WarmingTarget.withUnknownTimestamp(randomLongBetween(1, 1_000), randomLongBetween(1, 1_000));
        final var warmingTargets = new WarmingTargets();

        addInRandomOrder(warmingTargets, blob, withTimestamp, withoutTimestamp);

        assertThat(toMap(warmingTargets).get(blob).timestampMillis(), equalTo(timestampMillis));
    }

    public void testTotalBytesToWarmSumsTheEndOffsetsAndNotTheBlobSizes() {
        final var warmingTargets = new WarmingTargets();
        assertThat(warmingTargets.totalBytesToWarm(), equalTo(0L));

        final var endOffsets = randomList(1, 5, () -> randomLongBetween(1, 1_000));
        for (int i = 0; i < endOffsets.size(); i++) {
            final long endOffset = endOffsets.get(i);
            // a blob is always at least as large as the part of it that is warmed
            final long blobSize = endOffset + randomLongBetween(1, 1_000);
            warmingTargets.add(randomBlob(i + 1), WarmingTarget.withUnknownTimestamp(endOffset, blobSize));
        }

        assertThat(warmingTargets.size(), equalTo(endOffsets.size()));
        assertThat(warmingTargets.totalBytesToWarm(), equalTo(endOffsets.stream().mapToLong(Long::longValue).sum()));
    }

    public void testConcurrentCommitsOfTheSameBlobKeepTheFurthestEndOffset() {
        final var blob = randomBlob(1);
        final var endOffsets = randomList(8, 32, () -> randomLongBetween(1, 1_000_000));
        final var warmingTargets = new WarmingTargets();

        startInParallel(endOffsets.size(), i -> warmingTargets.setEndOffset(blob, endOffsets.get(i)));

        assertThat(toMap(warmingTargets), equalTo(Map.of(blob, WarmingTarget.withUnknownTimestamp(Collections.max(endOffsets), 0L))));
    }

    private static BccBlob randomBlob(long generation) {
        return new BccBlob(new PrimaryTermAndGeneration(randomLongBetween(1, 10), generation));
    }

    private static long randomKnownTimestamp() {
        return randomLongBetween(SharedBlobCacheService.MINIMAL_CACHE_TIMESTAMP, 1_000);
    }

    /// Adds the two targets of the same blob in either order, because the result must not depend on which commit is read first.
    private static void addInRandomOrder(WarmingTargets warmingTargets, BccBlob blob, WarmingTarget first, WarmingTarget second) {
        if (randomBoolean()) {
            warmingTargets.add(blob, first);
            warmingTargets.add(blob, second);
        } else {
            warmingTargets.add(blob, second);
            warmingTargets.add(blob, first);
        }
    }

    private static Map<BccBlob, WarmingTarget> toMap(WarmingTargets warmingTargets) {
        final var targets = new HashMap<BccBlob, WarmingTarget>();
        warmingTargets.forEach(targets::put);
        return targets;
    }
}
