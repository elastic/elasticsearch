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

        BlockReadPlanner.Plan plan = BlockReadPlanner.plan(offset, len, fileLength, B_2M, 6 * MIB, present);
        assertEquals(BlockReadPlanner.Mode.FULL_HIT, plan.mode());
        assertTrue(plan.missRuns().isEmpty());
        assertEquals(0L, plan.alignExpandExtraBytes());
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
        BlockReadPlanner.Plan plan = BlockReadPlanner.plan(1234L, B_2M / 2 - 1, fileLength, B_2M, 6 * MIB, new boolean[] { false });
        assertEquals(BlockReadPlanner.Mode.RANGE_FALLBACK, plan.mode());
        assertTrue(plan.hitBlocks().isEmpty());
        assertTrue(plan.missRuns().isEmpty());
        assertEquals(0L, plan.alignExpandExtraBytes());
    }

    public void testFullMissAtHalfBlockBoundaryAlignExpandsAndSplitsAtMaxGet() {
        // Exact B/2 boundary triggers ALIGN_EXPAND_MISS with 2x fetch ratio.
        long fileLength = 30L * B_2M;
        BlockReadPlanner.Plan boundary = BlockReadPlanner.plan(500_000L, B_2M / 2, fileLength, B_2M, 6 * MIB, new boolean[] { false });
        assertEquals(BlockReadPlanner.Mode.ALIGN_EXPAND_MISS, boundary.mode());
        assertEquals(1, boundary.missRuns().size());
        assertEquals(0L, boundary.missRuns().get(0).fetchAbsOffset());
        assertEquals(B_2M, boundary.missRuns().get(0).fetchLength());
        assertEquals(B_2M - B_2M / 2, boundary.alignExpandExtraBytes());

        // 24.6 MiB read starting at 100_000 (tail overlap 700_000 < B/2 so tail stays exact, not expanded).
        int readLen = 24 * MIB + 600_000;
        long offset = 100_000L;
        boolean[] allMiss = new boolean[13];
        BlockReadPlanner.Plan big = BlockReadPlanner.plan(offset, readLen, fileLength, B_2M, 6 * MIB, allMiss);
        assertEquals(BlockReadPlanner.Mode.ALIGN_EXPAND_MISS, big.mode());
        assertEquals(5, big.missRuns().size());
        assertEquals(6 * MIB, big.missRuns().get(0).fetchLength());
        assertEquals(6 * MIB, big.missRuns().get(1).fetchLength());
        assertEquals(6 * MIB, big.missRuns().get(2).fetchLength());
        assertEquals(6 * MIB, big.missRuns().get(3).fetchLength());
        assertEquals(700_000, big.missRuns().get(4).fetchLength());
        assertEquals(100_000L, big.alignExpandExtraBytes());
        int totalBlocksToCache = big.missRuns().stream().mapToInt(r -> r.blocksToCache().size()).sum();
        assertEquals(12, totalBlocksToCache);
    }

    public void testWorstCaseAmplificationRatiosAreStrictlyBounded() {
        long fileLength = 10L * B_2M;

        // 64 KiB partial hit straddling [H, M]: only 32 KiB in missing block 1 -> exact fetch, no caching, 0% amp.
        BlockReadPlanner.Plan smallPartial = BlockReadPlanner.plan(
            B_2M - 32 * 1024,
            64 * 1024,
            fileLength,
            B_2M,
            6 * MIB,
            new boolean[] { true, false }
        );
        assertEquals(BlockReadPlanner.Mode.PARTIAL_HIT, smallPartial.mode());
        assertEquals(1, smallPartial.missRuns().size());
        assertEquals((long) B_2M, smallPartial.missRuns().get(0).fetchAbsOffset());
        assertEquals(32 * 1024, smallPartial.missRuns().get(0).fetchLength());
        assertTrue(smallPartial.missRuns().get(0).blocksToCache().isEmpty());
        assertEquals(0L, smallPartial.alignExpandExtraBytes());

        // 1 MiB (B/2) full miss straddling [M0 (512 KiB), M1 (512 KiB)]: neither edge reaches B/2 -> exact 1 MiB GET (0% amp).
        BlockReadPlanner.Plan straddle = BlockReadPlanner.plan(
            B_2M - 512 * 1024,
            MIB,
            fileLength,
            B_2M,
            6 * MIB,
            new boolean[] { false, false }
        );
        assertEquals(BlockReadPlanner.Mode.ALIGN_EXPAND_MISS, straddle.mode());
        assertEquals(1, straddle.missRuns().size());
        assertEquals(B_2M - 512L * 1024, straddle.missRuns().get(0).fetchAbsOffset());
        assertEquals(MIB, straddle.missRuns().get(0).fetchLength());
        assertTrue(straddle.missRuns().get(0).blocksToCache().isEmpty());
        assertEquals(0L, straddle.alignExpandExtraBytes());

        // Read slightly over B spanning 3 blocks (head 1 byte, mid B, tail 1 byte): neither edge reaches B/2 -> 1x fetch, caches mid only.
        BlockReadPlanner.Plan threeSpanTinyEdges = BlockReadPlanner.plan(
            B_2M - 1L,
            B_2M + 2,
            fileLength,
            B_2M,
            6 * MIB,
            new boolean[] { false, false, false }
        );
        assertEquals(1, threeSpanTinyEdges.missRuns().size());
        assertEquals(B_2M + 2, threeSpanTinyEdges.missRuns().get(0).fetchLength());
        assertEquals(0L, threeSpanTinyEdges.alignExpandExtraBytes());
        assertEquals(
            List.of(1L),
            threeSpanTinyEdges.missRuns().get(0).blocksToCache().stream().map(BlockReadPlanner.BlockSlice::blockIndex).toList()
        );

        // Read spanning 3 blocks with exact B/2 head and tail edges (total 2*B): expands to 3*B (1.5x <= 2x).
        BlockReadPlanner.Plan threeSpanHalfEdges = BlockReadPlanner.plan(
            B_2M / 2L,
            2 * B_2M,
            fileLength,
            B_2M,
            6 * MIB,
            new boolean[] { false, false, false }
        );
        assertEquals(1, threeSpanHalfEdges.missRuns().size());
        assertEquals(3 * B_2M, threeSpanHalfEdges.missRuns().get(0).fetchLength());
        assertEquals((long) B_2M, threeSpanHalfEdges.alignExpandExtraBytes());
        assertEquals(3, threeSpanHalfEdges.missRuns().get(0).blocksToCache().size());
        assertTrue(threeSpanHalfEdges.missRuns().get(0).fetchLength() <= 2 * threeSpanHalfEdges.length());

        // Interior single-miss run inside a partial hit is marked isInterior() == true for zero-copy slice reads.
        BlockReadPlanner.Plan interior = BlockReadPlanner.plan(
            0L,
            4 * B_2M,
            fileLength,
            B_2M,
            6 * MIB,
            new boolean[] { true, false, false, true }
        );
        assertEquals(1, interior.missRuns().size());
        assertTrue(interior.missRuns().get(0).isInterior());
    }

    public void testPartialHitTrimsHeadTailAndSplitsAtCachedInteriorBlock() {
        long fileLength = 10L * B_2M;
        // [H, M, M, H] -> trims head & tail, single miss run covering blocks 1..2.
        BlockReadPlanner.Plan trimmed = BlockReadPlanner.plan(
            0L,
            4 * B_2M,
            fileLength,
            B_2M,
            6 * MIB,
            new boolean[] { true, false, false, true }
        );
        assertEquals(BlockReadPlanner.Mode.PARTIAL_HIT, trimmed.mode());
        assertEquals(2, trimmed.hitBlocks().size());
        assertEquals(1, trimmed.missRuns().size());
        assertEquals((long) B_2M, trimmed.missRuns().get(0).fetchAbsOffset());
        assertEquals(2 * B_2M, trimmed.missRuns().get(0).fetchLength());
        assertEquals(List.of(0L, 3L), trimmed.hitBlocks().stream().map(BlockReadPlanner.HitBlock::blockIndex).toList());

        // [M, H, M] -> always splits into 2 GETs around the cached interior block (no hole bridging).
        BlockReadPlanner.Plan split = BlockReadPlanner.plan(0L, 3 * B_2M, fileLength, B_2M, 6 * MIB, new boolean[] { false, true, false });
        assertEquals(BlockReadPlanner.Mode.PARTIAL_HIT, split.mode());
        assertEquals(2, split.missRuns().size());
        assertEquals(0L, split.missRuns().get(0).fetchAbsOffset());
        assertEquals(B_2M, split.missRuns().get(0).fetchLength());
        assertEquals(2L * B_2M, split.missRuns().get(1).fetchAbsOffset());
        assertEquals(B_2M, split.missRuns().get(1).fetchLength());
    }

    public void testAlignMaxMissGetBytes() {
        assertEquals(7 * MIB, BlockReadPlanner.alignMaxMissGetBytes(8 * MIB - 16, MIB));
        assertEquals(6 * MIB, BlockReadPlanner.alignMaxMissGetBytes(8 * MIB - 16, B_2M));
        assertEquals(4 * MIB, BlockReadPlanner.alignMaxMissGetBytes(8 * MIB - 16, 4 * MIB));
        assertEquals(B_2M, BlockReadPlanner.alignMaxMissGetBytes(1024, B_2M));
    }
}
