/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import java.util.ArrayList;
import java.util.List;

/**
 * Pure, lock-free planner decomposing a file-absolute read {@code [absOffset, absOffset + length)}
 * into block-aligned cache hits, coalesced remote miss runs, and small-read exact-range fallbacks.
 *
 * <p>Policy:
 * <ul>
 *   <li>All blocks covering the read are probed first so small reads still benefit from hits.</li>
 *   <li>Full miss with {@code length < blockSize / 2} routes to {@link Mode#RANGE_FALLBACK} for
 *       zero cold-miss read amplification.</li>
 *   <li>Full miss with {@code length >= blockSize / 2} align-expands to block boundaries (clamped
 *       to {@code [viewStart, viewEnd)} for range views).</li>
 *   <li>Partial hits trim cached head/tail blocks, coalesce contiguous missing runs up to
 *       {@code maxMissGetBytes}, and bridge interior cached holes only when the hole byte length
 *       is {@code <= maxCachedHoleBytes} and the merged span stays {@code <= maxMissGetBytes}.
 *       Bridged cached blocks and view-clipped blocks are never added to {@code blocksToCache}.</li>
 * </ul>
 */
final class BlockReadPlanner {

    private BlockReadPlanner() {}

    enum Mode {
        FULL_HIT,
        PARTIAL_HIT,
        ALIGN_EXPAND_MISS,
        RANGE_FALLBACK
    }

    /** A cached block overlapping the requested read. */
    record HitBlock(long blockIndex, long blockFileOffset, int expectedBlockLength, int sliceOffset, int sliceLength, int targetOffset) {}

    /** A complete, unclipped, missing block slice inside a fetched {@link MissRun} to offer to cache. */
    record BlockSlice(long blockIndex, int bufferOffset, int length) {}

    /** A single contiguous backing-store GET covering one or more missing blocks. */
    record MissRun(
        long fetchAbsOffset,
        int fetchLength,
        int bufferOverlapOffset,
        int targetOffset,
        int overlapLength,
        List<BlockSlice> blocksToCache
    ) {}

    /** Immutable execution plan for a single cacheable read. */
    record Plan(
        Mode mode,
        long absOffset,
        int length,
        long firstBlock,
        long lastBlock,
        List<HitBlock> hitBlocks,
        List<MissRun> missRuns,
        long alignExpandExtraBytes,
        long bridgedHoleBytes
    ) {}

    /** Exact expected byte length of {@code blockIndex} (short final block at EOF). */
    static int expectedBlockLength(long blockIndex, long fileLength, int blockSize) {
        long blockStart = Math.multiplyExact(blockIndex, (long) blockSize);
        long remaining = fileLength - blockStart;
        if (remaining <= 0L) {
            throw new IllegalArgumentException(
                "blockIndex [" + blockIndex + "] exceeds fileLength [" + fileLength + "] for blockSize [" + blockSize + "]"
            );
        }
        return (int) Math.min((long) blockSize, remaining);
    }

    /** Aligns {@code rawMaxMissGetBytes} down to a multiple of {@code blockSize} (minimum {@code blockSize}). */
    static int alignMaxMissGetBytes(int rawMaxMissGetBytes, int blockSize) {
        if (blockSize <= 0) {
            throw new IllegalArgumentException("blockSize must be positive, got [" + blockSize + "]");
        }
        if (rawMaxMissGetBytes <= blockSize) {
            return blockSize;
        }
        return (rawMaxMissGetBytes / blockSize) * blockSize;
    }

    static Plan plan(
        long absOffset,
        int length,
        long fileLength,
        long viewStart,
        long viewEnd,
        int blockSize,
        int maxCachedHoleBytes,
        int maxMissGetBytes,
        boolean[] blockPresent
    ) {
        if (absOffset < 0L || length <= 0 || fileLength <= 0L) {
            throw new IllegalArgumentException("invalid read bounds: offset=" + absOffset + " len=" + length + " fileLength=" + fileLength);
        }
        long reqEnd = Math.addExact(absOffset, (long) length);
        if (reqEnd > fileLength) {
            throw new IllegalArgumentException("read [" + absOffset + ", " + reqEnd + ") exceeds fileLength [" + fileLength + "]");
        }
        if (absOffset < viewStart || reqEnd > viewEnd) {
            throw new IllegalArgumentException(
                "read [" + absOffset + ", " + reqEnd + ") outside view [" + viewStart + ", " + viewEnd + ")"
            );
        }
        long firstBlock = absOffset / blockSize;
        long lastBlock = (reqEnd - 1L) / blockSize;
        int blockCount = Math.toIntExact(lastBlock - firstBlock + 1L);
        if (blockPresent.length != blockCount) {
            throw new IllegalArgumentException(
                "blockPresent length [" + blockPresent.length + "] != expected blockCount [" + blockCount + "]"
            );
        }

        int hitCount = 0;
        for (boolean present : blockPresent) {
            if (present) {
                hitCount++;
            }
        }

        if (hitCount == blockCount) {
            List<HitBlock> hits = buildHitBlocks(absOffset, reqEnd, fileLength, blockSize, firstBlock, lastBlock, blockPresent);
            return new Plan(Mode.FULL_HIT, absOffset, length, firstBlock, lastBlock, hits, List.of(), 0L, 0L);
        }

        if (hitCount == 0 && length < blockSize / 2) {
            return new Plan(Mode.RANGE_FALLBACK, absOffset, length, firstBlock, lastBlock, List.of(), List.of(), 0L, 0L);
        }

        List<HitBlock> hits = hitCount == 0
            ? List.of()
            : buildHitBlocks(absOffset, reqEnd, fileLength, blockSize, firstBlock, lastBlock, blockPresent);

        // Collect contiguous missing-block runs (automatically trims cached head and tail).
        List<BlockRun> rawRuns = new ArrayList<>();
        int idx = 0;
        while (idx < blockCount) {
            if (blockPresent[idx]) {
                idx++;
                continue;
            }
            int runStart = idx;
            while (idx < blockCount && blockPresent[idx] == false) {
                idx++;
            }
            rawRuns.add(new BlockRun(firstBlock + runStart, firstBlock + idx - 1L));
        }

        // Merge adjacent missing runs across small cached holes when within maxCachedHoleBytes and maxMissGetBytes.
        long effectiveMaxGet = Math.max((long) blockSize, maxMissGetBytes);
        long bridgedHoleBytes = 0L;
        List<BlockRun> mergedRuns = new ArrayList<>(rawRuns.size());
        BlockRun current = rawRuns.get(0);
        for (int i = 1; i < rawRuns.size(); i++) {
            BlockRun next = rawRuns.get(i);
            long holeBytes = 0L;
            for (long b = current.endBlock + 1L; b < next.startBlock; b++) {
                holeBytes += expectedBlockLength(b, fileLength, blockSize);
            }
            long mergedFetchStart = clampedStart(current.startBlock, blockSize, viewStart);
            long mergedFetchEnd = clampedEnd(next.endBlock, fileLength, blockSize, viewEnd);
            if (holeBytes <= maxCachedHoleBytes && (mergedFetchEnd - mergedFetchStart) <= effectiveMaxGet) {
                current = new BlockRun(current.startBlock, next.endBlock);
                bridgedHoleBytes += holeBytes;
            } else {
                mergedRuns.add(current);
                current = next;
            }
        }
        mergedRuns.add(current);

        // Split merged runs at effectiveMaxGet along block boundaries.
        List<MissRun> missRuns = new ArrayList<>();
        long alignExpandExtraBytes = 0L;
        for (BlockRun run : mergedRuns) {
            long chunkStart = run.startBlock;
            while (chunkStart <= run.endBlock) {
                long fetchStart = clampedStart(chunkStart, blockSize, viewStart);
                long chunkEnd = chunkStart;
                while (chunkEnd < run.endBlock) {
                    long candidateEnd = clampedEnd(chunkEnd + 1L, fileLength, blockSize, viewEnd);
                    if (candidateEnd - fetchStart > effectiveMaxGet) {
                        break;
                    }
                    chunkEnd++;
                }
                long fetchEnd = clampedEnd(chunkEnd, fileLength, blockSize, viewEnd);
                int fetchLen = Math.toIntExact(fetchEnd - fetchStart);

                long overlapStart = Math.max(fetchStart, absOffset);
                long overlapEnd = Math.min(fetchEnd, reqEnd);
                int overlapLen = Math.toIntExact(overlapEnd - overlapStart);
                int bufOverlapOffset = Math.toIntExact(overlapStart - fetchStart);
                int targetOffset = Math.toIntExact(overlapStart - absOffset);

                long headExtra = Math.max(0L, Math.min(fetchEnd, absOffset) - fetchStart);
                long tailExtra = Math.max(0L, fetchEnd - Math.max(fetchStart, reqEnd));
                alignExpandExtraBytes += headExtra + tailExtra;

                List<BlockSlice> toCache = new ArrayList<>();
                for (long b = chunkStart; b <= chunkEnd; b++) {
                    if (blockPresent[Math.toIntExact(b - firstBlock)]) {
                        // Never re-enqueue bridged interior cached blocks.
                        continue;
                    }
                    long bStartOffset = b * (long) blockSize;
                    int bLen = expectedBlockLength(b, fileLength, blockSize);
                    long bEndOffset = bStartOffset + bLen;
                    if (bStartOffset < fetchStart || bEndOffset > fetchEnd) {
                        // Clipped by a RangeStorageObject view: do not cache a truncated block.
                        continue;
                    }
                    toCache.add(new BlockSlice(b, Math.toIntExact(bStartOffset - fetchStart), bLen));
                }

                missRuns.add(new MissRun(fetchStart, fetchLen, bufOverlapOffset, targetOffset, overlapLen, List.copyOf(toCache)));
                chunkStart = chunkEnd + 1L;
            }
        }

        Mode mode = hitCount == 0 ? Mode.ALIGN_EXPAND_MISS : Mode.PARTIAL_HIT;
        return new Plan(
            mode,
            absOffset,
            length,
            firstBlock,
            lastBlock,
            hits,
            List.copyOf(missRuns),
            alignExpandExtraBytes,
            bridgedHoleBytes
        );
    }

    private static List<HitBlock> buildHitBlocks(
        long absOffset,
        long reqEnd,
        long fileLength,
        int blockSize,
        long firstBlock,
        long lastBlock,
        boolean[] blockPresent
    ) {
        List<HitBlock> hits = new ArrayList<>();
        for (long b = firstBlock; b <= lastBlock; b++) {
            if (blockPresent[Math.toIntExact(b - firstBlock)] == false) {
                continue;
            }
            long bStartOffset = b * (long) blockSize;
            int expectedLen = expectedBlockLength(b, fileLength, blockSize);
            long bEndOffset = bStartOffset + expectedLen;
            long sliceAbsStart = Math.max(absOffset, bStartOffset);
            long sliceAbsEnd = Math.min(reqEnd, bEndOffset);
            int sliceOffset = Math.toIntExact(sliceAbsStart - bStartOffset);
            int sliceLength = Math.toIntExact(sliceAbsEnd - sliceAbsStart);
            int targetOffset = Math.toIntExact(sliceAbsStart - absOffset);
            hits.add(new HitBlock(b, bStartOffset, expectedLen, sliceOffset, sliceLength, targetOffset));
        }
        return List.copyOf(hits);
    }

    private static long clampedStart(long blockIndex, int blockSize, long viewStart) {
        return Math.max(blockIndex * (long) blockSize, viewStart);
    }

    private static long clampedEnd(long blockIndex, long fileLength, int blockSize, long viewEnd) {
        long alignedEnd = Math.min(fileLength, (blockIndex + 1L) * (long) blockSize);
        return Math.min(alignedEnd, viewEnd);
    }

    private record BlockRun(long startBlock, long endBlock) {}
}
