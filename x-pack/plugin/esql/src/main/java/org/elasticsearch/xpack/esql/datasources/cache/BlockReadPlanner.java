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
 * Pure, lock-free planner decomposing a whole-file read {@code [absOffset, absOffset + length)}
 * into block-aligned cache hits, coalesced remote miss runs, and small-read exact-range fallbacks.
 *
 * <p>Policy:
 * <ul>
 *   <li>All blocks covering the read are probed first so small reads still benefit from hits.</li>
 *   <li>Full miss with {@code length < blockSize / 2} routes to {@link Mode#RANGE_FALLBACK} for
 *       zero cold-miss read amplification.</li>
 *   <li>An edge block is expanded to its block boundary only when the request covers the entire
 *       block or at least {@code blockSize / 2} bytes of it; otherwise the exact overlap slice is
 *       fetched without caching that block. Consequently, a partial hit with
 *       {@code length < blockSize / 2} always fetches only the exact missing bytes with zero
 *       amplification and no block offer.</li>
 *   <li>Contiguous missing-block runs are coalesced up to {@code maxMissGetBytes}.</li>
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

    /** A complete missing block slice inside a fetched {@link MissRun} to offer to cache. */
    record BlockSlice(long blockIndex, int bufferOffset, int length) {}

    /** A single contiguous backing-store GET covering one or more missing blocks. */
    record MissRun(
        long fetchAbsOffset,
        int fetchLength,
        int bufferOverlapOffset,
        int targetOffset,
        int overlapLength,
        List<BlockSlice> blocksToCache
    ) {
        /** True when this run fits entirely inside the requested read range (no head/tail expansion). */
        boolean isInterior() {
            return bufferOverlapOffset == 0 && overlapLength == fetchLength;
        }
    }

    /** Immutable execution plan for a single cacheable whole-file read. */
    record Plan(
        Mode mode,
        long absOffset,
        int length,
        long firstBlock,
        long lastBlock,
        List<HitBlock> hitBlocks,
        List<MissRun> missRuns,
        long alignExpandExtraBytes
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

    static Plan plan(long absOffset, int length, long fileLength, int blockSize, int maxMissGetBytes, boolean[] blockPresent) {
        if (absOffset < 0L || length <= 0 || fileLength <= 0L) {
            throw new IllegalArgumentException("invalid read bounds: offset=" + absOffset + " len=" + length + " fileLength=" + fileLength);
        }
        long reqEnd = Math.addExact(absOffset, (long) length);
        if (reqEnd > fileLength) {
            throw new IllegalArgumentException("read [" + absOffset + ", " + reqEnd + ") exceeds fileLength [" + fileLength + "]");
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
            return new Plan(Mode.FULL_HIT, absOffset, length, firstBlock, lastBlock, hits, List.of(), 0L);
        }

        if (hitCount == 0 && length < blockSize / 2) {
            return new Plan(Mode.RANGE_FALLBACK, absOffset, length, firstBlock, lastBlock, List.of(), List.of(), 0L);
        }

        List<HitBlock> hits = hitCount == 0
            ? List.of()
            : buildHitBlocks(absOffset, reqEnd, fileLength, blockSize, firstBlock, lastBlock, blockPresent);

        // Collect contiguous missing-block runs (automatically trims cached head and tail).
        List<BlockRun> runs = new ArrayList<>();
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
            runs.add(new BlockRun(firstBlock + runStart, firstBlock + idx - 1L));
        }

        // Split contiguous missing runs at effectiveMaxGet along block boundaries.
        long effectiveMaxGet = Math.max((long) blockSize, maxMissGetBytes);
        List<MissRun> missRuns = new ArrayList<>();
        long alignExpandExtraBytes = 0L;
        for (BlockRun run : runs) {
            long chunkStart = run.startBlock;
            while (chunkStart <= run.endBlock) {
                long fetchStart = runFetchStart(chunkStart, absOffset, reqEnd, fileLength, blockSize);
                long chunkEnd = chunkStart;
                while (chunkEnd < run.endBlock) {
                    long candidateEnd = runFetchEnd(chunkEnd + 1L, absOffset, reqEnd, fileLength, blockSize);
                    if (candidateEnd - fetchStart > effectiveMaxGet) {
                        break;
                    }
                    chunkEnd++;
                }
                long fetchEnd = runFetchEnd(chunkEnd, absOffset, reqEnd, fileLength, blockSize);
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
                    long bStartOffset = b * (long) blockSize;
                    int bLen = expectedBlockLength(b, fileLength, blockSize);
                    long bEndOffset = bStartOffset + bLen;
                    if (bStartOffset < fetchStart || bEndOffset > fetchEnd) {
                        // Unexpanded partial edge block: do not cache a truncated slice.
                        continue;
                    }
                    toCache.add(new BlockSlice(b, Math.toIntExact(bStartOffset - fetchStart), bLen));
                }

                missRuns.add(new MissRun(fetchStart, fetchLen, bufOverlapOffset, targetOffset, overlapLen, List.copyOf(toCache)));
                chunkStart = chunkEnd + 1L;
            }
        }

        Mode mode = hitCount == 0 ? Mode.ALIGN_EXPAND_MISS : Mode.PARTIAL_HIT;
        return new Plan(mode, absOffset, length, firstBlock, lastBlock, hits, List.copyOf(missRuns), alignExpandExtraBytes);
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

    /**
     * Computes the fetch start for {@code blockIndex}. Expands to the block boundary only when the
     * request covers the entire block or at least {@code blockSize / 2} bytes of it (bounding
     * edge read amplification to {@code <= 2x} and keeping small partial-hit misses exact).
     */
    private static long runFetchStart(long blockIndex, long absOffset, long reqEnd, long fileLength, int blockSize) {
        long bStart = blockIndex * (long) blockSize;
        int bLen = expectedBlockLength(blockIndex, fileLength, blockSize);
        long bEnd = bStart + bLen;
        long overlapStart = Math.max(absOffset, bStart);
        long overlapEnd = Math.min(reqEnd, bEnd);
        long overlapLen = overlapEnd - overlapStart;
        if (overlapLen == bLen || overlapLen >= blockSize / 2) {
            return bStart;
        }
        return overlapStart;
    }

    /** Computes the fetch end for {@code blockIndex} using the same {@code >= blockSize / 2} edge gate. */
    private static long runFetchEnd(long blockIndex, long absOffset, long reqEnd, long fileLength, int blockSize) {
        long bStart = blockIndex * (long) blockSize;
        int bLen = expectedBlockLength(blockIndex, fileLength, blockSize);
        long bEnd = bStart + bLen;
        long overlapStart = Math.max(absOffset, bStart);
        long overlapEnd = Math.min(reqEnd, bEnd);
        long overlapLen = overlapEnd - overlapStart;
        if (overlapLen == bLen || overlapLen >= blockSize / 2) {
            return bEnd;
        }
        return overlapEnd;
    }

    private record BlockRun(long startBlock, long endBlock) {}
}
