/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.test.ESTestCase;

import java.util.List;

public class BlockReadPlannerTests extends ESTestCase {

    private static final int MIB = 1024 * 1024;
    private static final int B_2M = 2 * MIB;

    public void testFullHitSingleMultiAndShortEofBlock() {
        long fileLength = 5L * B_2M + 300_000L; // 6 blocks, last block short (300_000 bytes)
        long offset = B_2M + 512L;
        int len = (int) (fileLength - offset); // covers blocks 1..5
        boolean[] present = { true, true, true, true, true };

        BlockReadPlanner.Plan plan = BlockReadPlanner.plan(offset, len, fileLength, 0L, fileLength, B_2M, MIB, 6 * MIB, present);
        assertEquals(BlockReadPlanner.Mode.FULL_HIT, plan.mode());
        assertTrue(plan.missRuns().isEmpty());
        assertEquals(0L, plan.alignExpandExtraBytes());
        assertEquals(0L, plan.bridgedHoleBytes());
        assertEquals(5, plan.hitBlocks().size());

        // Head partial block (block 1)
        BlockReadPlanner.HitBlock head = plan.hitBlocks().get(0);
        assertEquals(1L, head.blockIndex());
        assertEquals(512, head.sliceOffset());
        assertEquals(B_2M - 512, head.sliceLength());
        assertEquals(0, head.targetOffset());

        // Interior full block (block 2)
        BlockReadPlanner.HitBlock mid = plan.hitBlocks().get(1);
        assertEquals(2L, mid.blockIndex());
        assertEquals(0, mid.sliceOffset());
        assertEquals(B_2M, mid.sliceLength());
        assertEquals(B_2M - 512, mid.targetOffset());

        // EOF short tail block (block 5)
        BlockReadPlanner.HitBlock tail = plan.hitBlocks().get(4);
        assertEquals(5L, tail.blockIndex());
        assertEquals(300_000, tail.expectedBlockLength());
        assertEquals(0, tail.sliceOffset());
        assertEquals(300_000, tail.sliceLength());
        assertEquals(len - 300_000, tail.targetOffset());
    }

    public void testSmallFullMissRoutesToRangeFallbackWithZeroAmplification() {
        long fileLength = 10L * B_2M;
        BlockReadPlanner.Plan plan = BlockReadPlanner.plan(
            1234L,
            B_2M / 2 - 1,
            fileLength,
            0L,
            fileLength,
            B_2M,
            MIB,
            6 * MIB,
            new boolean[] { false }
        );
        assertEquals(BlockReadPlanner.Mode.RANGE_FALLBACK, plan.mode());
        assertTrue(plan.hitBlocks().isEmpty());
        assertTrue(plan.missRuns().isEmpty());
        assertEquals(0L, plan.alignExpandExtraBytes());
        assertEquals(0L, plan.bridgedHoleBytes());
    }

    public void testFullMissAtHalfBlockBoundaryAlignExpandsAndSplitsAtMaxGet() {
        // Exact B/2 boundary triggers ALIGN_EXPAND_MISS.
        long fileLength = 30L * B_2M;
        BlockReadPlanner.Plan boundary = BlockReadPlanner.plan(
            500_000L,
            B_2M / 2,
            fileLength,
            0L,
            fileLength,
            B_2M,
            MIB,
            6 * MIB,
            new boolean[] { false }
        );
        assertEquals(BlockReadPlanner.Mode.ALIGN_EXPAND_MISS, boundary.mode());
        assertEquals(1, boundary.missRuns().size());
        assertEquals(0L, boundary.missRuns().get(0).fetchAbsOffset());
        assertEquals(B_2M, boundary.missRuns().get(0).fetchLength());
        assertEquals(B_2M - B_2M / 2, boundary.alignExpandExtraBytes());

        // 24.6 MiB read aligned at B=2 MiB, maxMissGet=6 MiB -> 13 blocks -> 4x6 MiB + 1x2 MiB (5 parallel GETs).
        int readLen = 24 * MIB + 600_000;
        long offset = 100_000L;
        boolean[] allMiss = new boolean[13];
        BlockReadPlanner.Plan big = BlockReadPlanner.plan(offset, readLen, fileLength, 0L, fileLength, B_2M, MIB, 6 * MIB, allMiss);
        assertEquals(BlockReadPlanner.Mode.ALIGN_EXPAND_MISS, big.mode());
        assertEquals(5, big.missRuns().size());
        assertEquals(6 * MIB, big.missRuns().get(0).fetchLength());
        assertEquals(6 * MIB, big.missRuns().get(1).fetchLength());
        assertEquals(6 * MIB, big.missRuns().get(2).fetchLength());
        assertEquals(6 * MIB, big.missRuns().get(3).fetchLength());
        assertEquals(2 * MIB, big.missRuns().get(4).fetchLength());
        assertEquals(13L * B_2M - readLen, big.alignExpandExtraBytes());
        assertEquals(0L, big.bridgedHoleBytes());
        int totalBlocksToCache = big.missRuns().stream().mapToInt(r -> r.blocksToCache().size()).sum();
        assertEquals(13, totalBlocksToCache);
    }

    public void testPartialHitTrimsHeadTailAndSplitsHoleLargerThanCap() {
        long fileLength = 10L * B_2M;
        // [H, M, M, H] -> trims head & tail, single miss run covering blocks 1..2.
        BlockReadPlanner.Plan trimmed = BlockReadPlanner.plan(
            0L,
            4 * B_2M,
            fileLength,
            0L,
            fileLength,
            B_2M,
            MIB,
            6 * MIB,
            new boolean[] { true, false, false, true }
        );
        assertEquals(BlockReadPlanner.Mode.PARTIAL_HIT, trimmed.mode());
        assertEquals(2, trimmed.hitBlocks().size());
        assertEquals(1, trimmed.missRuns().size());
        assertEquals((long) B_2M, trimmed.missRuns().get(0).fetchAbsOffset());
        assertEquals(2 * B_2M, trimmed.missRuns().get(0).fetchLength());
        assertEquals(List.of(0L, 3L), trimmed.hitBlocks().stream().map(BlockReadPlanner.HitBlock::blockIndex).toList());

        // [M, H(2 MiB), M] with maxCachedHoleBytes=1 MiB -> splits into 2 GETs, bridgedHoleBytes == 0.
        BlockReadPlanner.Plan split = BlockReadPlanner.plan(
            0L,
            3 * B_2M,
            fileLength,
            0L,
            fileLength,
            B_2M,
            MIB,
            6 * MIB,
            new boolean[] { false, true, false }
        );
        assertEquals(BlockReadPlanner.Mode.PARTIAL_HIT, split.mode());
        assertEquals(2, split.missRuns().size());
        assertEquals(0L, split.missRuns().get(0).fetchAbsOffset());
        assertEquals(B_2M, split.missRuns().get(0).fetchLength());
        assertEquals(2L * B_2M, split.missRuns().get(1).fetchAbsOffset());
        assertEquals(B_2M, split.missRuns().get(1).fetchLength());
        assertEquals(0L, split.bridgedHoleBytes());
    }

    public void testPartialHitBridgesSmallHoleWithoutReCachingItAndRespectsMaxGet() {
        int b1M = MIB;
        long fileLength = 10L * b1M;
        // [M, H(1 MiB), M] with maxCachedHoleBytes=1 MiB, maxMissGet=4 MiB -> bridges into 1 GET, excludes H from blocksToCache.
        BlockReadPlanner.Plan bridged = BlockReadPlanner.plan(
            0L,
            3 * b1M,
            fileLength,
            0L,
            fileLength,
            b1M,
            MIB,
            4 * b1M,
            new boolean[] { false, true, false }
        );
        assertEquals(BlockReadPlanner.Mode.PARTIAL_HIT, bridged.mode());
        assertEquals(1, bridged.missRuns().size());
        assertEquals(0L, bridged.missRuns().get(0).fetchAbsOffset());
        assertEquals(3 * b1M, bridged.missRuns().get(0).fetchLength());
        assertEquals(MIB, bridged.bridgedHoleBytes());
        assertEquals(
            List.of(0L, 2L),
            bridged.missRuns().get(0).blocksToCache().stream().map(BlockReadPlanner.BlockSlice::blockIndex).toList()
        );

        // Same [M, H(1 MiB), M], but maxMissGet=2 MiB -> cannot merge across hole without exceeding cap -> splits.
        BlockReadPlanner.Plan unmerged = BlockReadPlanner.plan(
            0L,
            3 * b1M,
            fileLength,
            0L,
            fileLength,
            b1M,
            MIB,
            2 * b1M,
            new boolean[] { false, true, false }
        );
        assertEquals(2, unmerged.missRuns().size());
        assertEquals(0L, unmerged.bridgedHoleBytes());
    }

    public void testRangeViewClampsFetchAndSkipsCachingClippedBlocks() {
        long fileLength = 4L * B_2M;
        long viewStart = 500_000L; // mid block 0
        long viewEnd = 2L * B_2M + 700_000L; // mid block 2
        int readLen = (int) (viewEnd - viewStart);
        boolean[] allMiss = { false, false, false };

        BlockReadPlanner.Plan plan = BlockReadPlanner.plan(viewStart, readLen, fileLength, viewStart, viewEnd, B_2M, MIB, 6 * MIB, allMiss);
        assertEquals(BlockReadPlanner.Mode.ALIGN_EXPAND_MISS, plan.mode());
        assertEquals(1, plan.missRuns().size());
        BlockReadPlanner.MissRun run = plan.missRuns().get(0);
        assertEquals(viewStart, run.fetchAbsOffset());
        assertEquals(readLen, run.fetchLength());
        assertEquals(0L, plan.alignExpandExtraBytes());
        // Only full interior block 1 should be cached; clipped blocks 0 and 2 must be skipped.
        assertEquals(1, run.blocksToCache().size());
        assertEquals(1L, run.blocksToCache().get(0).blockIndex());
        assertEquals((int) (B_2M - viewStart), run.blocksToCache().get(0).bufferOffset());
        assertEquals(B_2M, run.blocksToCache().get(0).length());
    }

    public void testAlignMaxMissGetBytes() {
        assertEquals(6 * MIB, BlockReadPlanner.alignMaxMissGetBytes(8 * MIB - 16, B_2M));
        assertEquals(8 * MIB, BlockReadPlanner.alignMaxMissGetBytes(8 * MIB, B_2M));
        assertEquals(B_2M, BlockReadPlanner.alignMaxMissGetBytes(1024, B_2M));
        assertEquals(4 * MIB, BlockReadPlanner.alignMaxMissGetBytes(8 * MIB - 16, 4 * MIB));
    }
}
