/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;

import java.util.concurrent.ConcurrentMap;
import java.util.function.BiConsumer;

/// How far to warm each batched compound commit (BCC) blob during one search shard recovery.
///
/// For each blob, targets are merged: the furthest end offset wins. A blob size of 0 means the size is not known yet.
/// [#setBlobSize] fills it in.
public final class WarmingTargets {

    /// A blob region to warm: the up-to (exclusive) offset in the blob to fetch, together with the representative data timestamp
    /// to stamp the warmed regions with.
    public record WarmingTarget(long endOffset, long blobSize, long timestampMillis) {
        /// A target with an unknown timestamp, for callers that only know how far to warm.
        public static WarmingTarget withUnknownTimestamp(long endOffset, long blobSize) {
            return new WarmingTarget(endOffset, blobSize, SharedBlobCacheService.UNKNOWN_TIMESTAMP);
        }

        /// A target with an unknown blob size, for callers that know how far to warm before they know the size of the blob. The size is
        /// filled in later with [WarmingTargets#setBlobSize].
        public static WarmingTarget withUnknownBlobSize(long endOffset, long timestampMillis) {
            return new WarmingTarget(endOffset, 0L, timestampMillis);
        }

        /// A target that only says how far to warm. Its blob size (0) and its timestamp (unknown) never win a merge, so adding it to a
        /// blob that already has them keeps them.
        public static WarmingTarget withOnlyEndOffset(long endOffset) {
            return new WarmingTarget(endOffset, 0L, SharedBlobCacheService.UNKNOWN_TIMESTAMP);
        }

        /// Merges two warming targets for the same blob: takes the furthest end offset, the larger blob size
        /// (0 is a sentinel for "not yet known"), and the most recent known timestamp.
        private WarmingTarget merge(WarmingTarget other) {
            return new WarmingTarget(
                Math.max(endOffset(), other.endOffset()),
                Math.max(blobSize(), other.blobSize()),
                BlobFileRanges.mostRecentKnownTimestamp(timestampMillis(), other.timestampMillis())
            );
        }
    }

    // concurrent, because the callbacks that read the commits of a shard run on several threads
    private final ConcurrentMap<BccBlob, WarmingTarget> targets = ConcurrentCollections.newConcurrentMap();

    /// The targets of a single blob.
    public static WarmingTargets of(BccBlob blob, WarmingTarget target) {
        final var warmingTargets = new WarmingTargets();
        warmingTargets.add(blob, target);
        return warmingTargets;
    }

    /// Adds the target of a blob. If the blob already has a target, the two are merged.
    public void add(BccBlob blob, WarmingTarget target) {
        targets.merge(blob, target, WarmingTarget::merge);
    }

    /// Sets how far to warm a blob. If the blob already has an end offset, the larger one is kept, because several commits can share a
    /// blob. The size and the timestamp of an existing target do not change.
    ///
    /// A blob without a target gets one with a size of 0, until [#setBlobSize] is called for it, and an unknown timestamp, so the warmed
    /// regions are not stamped with a data timestamp.
    public void setEndOffset(BccBlob blob, long endOffset) {
        add(blob, WarmingTarget.withOnlyEndOffset(endOffset));
    }

    /// Records the size of a blob, once it is known. The blob must already have a target.
    public void setBlobSize(BccBlob blob, long blobSize) {
        assert targets.containsKey(blob) : blob;
        add(blob, WarmingTarget.withUnknownTimestamp(0L, blobSize));
    }

    /// Whether the size of every blob is known, for use in an assertion. The size of a blob is 0 until [#setBlobSize] is called for it.
    public boolean allBlobSizesKnown() {
        return targets.values().stream().allMatch(target -> target.blobSize() > 0);
    }

    /// The number of bytes to warm, summed over all blobs.
    public long totalBytesToWarm() {
        return targets.values().stream().mapToLong(WarmingTarget::endOffset).sum();
    }

    public int size() {
        return targets.size();
    }

    /// Calls the consumer with each blob and its target, in no particular order.
    public void forEach(BiConsumer<BccBlob, WarmingTarget> consumer) {
        targets.forEach(consumer);
    }
}
