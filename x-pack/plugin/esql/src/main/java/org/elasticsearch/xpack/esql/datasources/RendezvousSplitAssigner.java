/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Coordinator-independent bounded-load Rendezvous Hashing (HRW) split assigner.
 *
 * <p>Today's LPT and round-robin strategies iterate eligible nodes in {@code DiscoveryNodes}
 * map order (salted per JVM), so different coordinators map identical files to different workers.
 * Hashing each split against {@link DiscoveryNode#getId()} makes placement deterministic across
 * coordinators and restarts while keeping load skew bounded via {@link #LOAD_FACTOR}.
 *
 * <p>Affinity keys use 256 MiB byte-range granules {@code (location, offset >>> 28)} so every
 * split of a file &le; 256 MiB shares one preferred owner (1 footer read and 1 parsed-footer
 * cache entry cluster-wide), while giant single files spread evenly across workers without
 * depending on the query's split set or sizing.
 */
public final class RendezvousSplitAssigner {

    /** Bit shift defining 256 MiB affinity granules for {@link FileSplit} byte offsets. */
    public static final int GRANULE_SHIFT = 28;

    /** Maximum allowed load ratio ({@code eps = 0.03}) over the average before spilling. */
    public static final double LOAD_FACTOR = 1.03;

    private static final long GOLDEN_RATIO = 0x9E3779B97F4A7C15L;

    private RendezvousSplitAssigner() {}

    /**
     * Returns the affinity key hash for {@code split}, or {@code null} when the split has no
     * file-granule affinity (for example non-file splits). For {@link CoalescedSplit}, walks
     * down to the first leaf child because affinity-bucketed coalescing ensures every child
     * shares the same HRW owner.
     */
    @Nullable
    public static Long splitAffinityHash(ExternalSplit split) {
        FileSplit leaf = affinityLeaf(split);
        if (leaf == null) {
            return null;
        }
        long pathHash = murmur64(leaf.path().toString());
        long granule = leaf.offset() >>> GRANULE_SHIFT;
        return mix64(pathHash ^ (granule * GOLDEN_RATIO));
    }

    /** Returns the 64-bit hash of a {@link DiscoveryNode#getId()}. */
    public static long nodeHash(String nodeId) {
        return murmur64(nodeId);
    }

    /** Computes the HRW score for pairing a split hash with a node hash. */
    public static long score(long splitHash, long nodeHash) {
        return mix64(splitHash ^ (nodeHash * GOLDEN_RATIO));
    }

    /**
     * Returns the highest-scoring candidate node id for {@code split}, breaking ties
     * deterministically by lexicographical {@code nodeId} order (never by list index).
     * Returns {@code null} when {@code candidateNodeIds} is empty or {@code split} has no
     * affinity key.
     */
    @Nullable
    public static String preferredNodeId(ExternalSplit split, List<String> candidateNodeIds) {
        if (candidateNodeIds.isEmpty()) {
            return null;
        }
        Long splitHash = splitAffinityHash(split);
        if (splitHash == null) {
            return null;
        }
        if (candidateNodeIds.size() == 1) {
            return candidateNodeIds.getFirst();
        }
        long sh = splitHash;
        String bestId = null;
        long bestScore = 0L;
        for (String nodeId : candidateNodeIds) {
            long s = score(sh, nodeHash(nodeId));
            if (bestId == null || s > bestScore || (s == bestScore && nodeId.compareTo(bestId) < 0)) {
                bestId = nodeId;
                bestScore = s;
            }
        }
        return bestId;
    }

    /**
     * Returns the index of the highest-scoring owner for {@code split} in {@code sortedNodeHashes}
     * (sorted by ascending {@link DiscoveryNode#getId()}), or {@code -1} when
     * {@code sortedNodeHashes} is empty or {@code split} has no affinity key.
     */
    public static int preferredNodeIndex(ExternalSplit split, long[] sortedNodeHashes) {
        if (sortedNodeHashes.length == 0) {
            return -1;
        }
        Long splitHash = splitAffinityHash(split);
        if (splitHash == null) {
            return -1;
        }
        if (sortedNodeHashes.length == 1) {
            return 0;
        }
        long sh = splitHash;
        int bestIdx = 0;
        long bestScore = score(sh, sortedNodeHashes[0]);
        for (int i = 1; i < sortedNodeHashes.length; i++) {
            long s = score(sh, sortedNodeHashes[i]);
            // sortedNodeHashes is ordered by ascending nodeId, so strict `>` breaks ties by smaller nodeId.
            if (s > bestScore) {
                bestIdx = i;
                bestScore = s;
            }
        }
        return bestIdx;
    }

    /**
     * Returns {@code true} when {@code targetIdx} is the highest-scoring owner for {@code split}
     * against precomputed {@code sortedNodeHashes} (sorted by ascending {@link DiscoveryNode#getId()}).
     * Avoids rehashing node ids and string comparisons on hot pull paths.
     */
    public static boolean isPreferredOwner(ExternalSplit split, int targetIdx, long[] sortedNodeHashes) {
        if (targetIdx < 0 || targetIdx >= sortedNodeHashes.length) {
            return false;
        }
        return preferredNodeIndex(split, sortedNodeHashes) == targetIdx;
    }

    /**
     * Computes the count-based bounded-load cap for {@code splitCount} splits across
     * {@code nodeCount} nodes. Uses {@code max(ceilDiv(n, N), floor(n * 1.03 / N))} so small
     * counts never receive an extra full split of headroom (e.g. 3-on-3 stays cap 1 -> 1/1/1,
     * 6-on-3 stays cap 2 -> 2/2/2).
     */
    static int unknownSizeCap(int splitCount, int nodeCount) {
        return Math.max(Math.ceilDiv(splitCount, nodeCount), (int) Math.floor((double) splitCount * LOAD_FACTOR / nodeCount));
    }

    /**
     * Assigns {@code splits} to {@code nodes} using bounded-load Rendezvous Hashing.
     * The returned map keys are sorted by {@link DiscoveryNode#getId()} so assignment and
     * iteration order are independent of input {@code nodes} ordering.
     */
    public static Map<String, List<ExternalSplit>> assign(List<ExternalSplit> splits, List<DiscoveryNode> nodes, boolean allHaveSize) {
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("nodes must not be empty");
        }
        int nodeCount = nodes.size();
        String[] nodeIds = new String[nodeCount];
        for (int i = 0; i < nodeCount; i++) {
            nodeIds[i] = nodes.get(i).getId();
        }
        Arrays.sort(nodeIds);

        Map<String, List<ExternalSplit>> assignments = new LinkedHashMap<>(nodeCount * 2);
        for (String nodeId : nodeIds) {
            assignments.put(nodeId, new ArrayList<>());
        }
        if (splits.isEmpty()) {
            return assignments;
        }
        if (nodeCount == 1) {
            assignments.get(nodeIds[0]).addAll(splits);
            return assignments;
        }

        long[] nodeHashes = new long[nodeCount];
        for (int i = 0; i < nodeCount; i++) {
            nodeHashes[i] = nodeHash(nodeIds[i]);
        }

        int n = splits.size();
        long[] splitHashes = new long[n];
        boolean[] hasAffinity = new boolean[n];
        for (int i = 0; i < n; i++) {
            Long sh = splitAffinityHash(splits.get(i));
            if (sh != null) {
                hasAffinity[i] = true;
                splitHashes[i] = sh;
            }
        }

        if (allHaveSize) {
            assignKnownSizes(splits, nodeIds, nodeHashes, splitHashes, hasAffinity, assignments);
        } else {
            assignUnknownSizes(splits, nodeIds, nodeHashes, splitHashes, hasAffinity, assignments);
        }
        return assignments;
    }

    private static void assignKnownSizes(
        List<ExternalSplit> splits,
        String[] nodeIds,
        long[] nodeHashes,
        long[] splitHashes,
        boolean[] hasAffinity,
        Map<String, List<ExternalSplit>> assignments
    ) {
        int n = splits.size();
        int nodeCount = nodeIds.length;
        long[] costs = new long[n];
        long totalCost = 0L;
        Integer[] order = new Integer[n];
        for (int i = 0; i < n; i++) {
            long cost = SplitCoalescer.claimCost(splits.get(i));
            costs[i] = cost;
            totalCost = saturatingAdd(totalCost, cost);
            order[i] = i;
        }
        // LPT order; break ties deterministically by affinity hash so input order cannot perturb spills.
        Arrays.sort(order, (a, b) -> {
            int c = Long.compare(costs[b], costs[a]);
            if (c != 0) {
                return c;
            }
            if (hasAffinity[a] != hasAffinity[b]) {
                return hasAffinity[a] ? -1 : 1;
            }
            return Long.compare(splitHashes[a], splitHashes[b]);
        });

        long avgCost = Math.ceilDiv(totalCost, nodeCount);
        long cap = Math.max(1L, (long) Math.ceil(avgCost * LOAD_FACTOR));
        long[] nodeLoads = new long[nodeCount];

        for (int idx : order) {
            long cost = costs[idx];
            int chosen = pickNode(nodeLoads, nodeHashes, hasAffinity[idx], splitHashes[idx], cost, cap);
            assignments.get(nodeIds[chosen]).add(splits.get(idx));
            nodeLoads[chosen] = saturatingAdd(nodeLoads[chosen], cost);
        }
    }

    private static void assignUnknownSizes(
        List<ExternalSplit> splits,
        String[] nodeIds,
        long[] nodeHashes,
        long[] splitHashes,
        boolean[] hasAffinity,
        Map<String, List<ExternalSplit>> assignments
    ) {
        int n = splits.size();
        int nodeCount = nodeIds.length;
        Integer[] order = new Integer[n];
        for (int i = 0; i < n; i++) {
            order[i] = i;
        }
        // Sort deterministically by affinity hash so unknown-size placement is independent of input order.
        Arrays.sort(order, (a, b) -> {
            if (hasAffinity[a] != hasAffinity[b]) {
                return hasAffinity[a] ? -1 : 1;
            }
            return Long.compare(splitHashes[a], splitHashes[b]);
        });

        long cap = unknownSizeCap(n, nodeCount);
        long[] nodeCounts = new long[nodeCount];

        for (int idx : order) {
            int chosen = pickNode(nodeCounts, nodeHashes, hasAffinity[idx], splitHashes[idx], 1L, cap);
            assignments.get(nodeIds[chosen]).add(splits.get(idx));
            nodeCounts[chosen]++;
        }
    }

    /**
     * Picks the highest-scoring node satisfying {@code load == 0 || load + cost <= cap}.
     * Falls back to minimum load, breaking ties by highest HRW score and then lexicographical
     * node id (guaranteed by {@code nodeIds} being sorted ascending).
     */
    private static int pickNode(long[] nodeLoads, long[] nodeHashes, boolean hasAffinity, long splitHash, long cost, long cap) {
        int nodeCount = nodeLoads.length;
        if (hasAffinity == false) {
            int minIdx = 0;
            long minLoad = nodeLoads[0];
            for (int j = 1; j < nodeCount; j++) {
                if (nodeLoads[j] < minLoad) {
                    minLoad = nodeLoads[j];
                    minIdx = j;
                }
            }
            return minIdx;
        }

        int bestFitIdx = -1;
        long bestFitScore = 0L;
        int minLoadIdx = -1;
        long minLoad = Long.MAX_VALUE;
        long minLoadScore = 0L;

        for (int j = 0; j < nodeCount; j++) {
            long load = nodeLoads[j];
            long s = score(splitHash, nodeHashes[j]);
            // nodeIds is sorted ascending, so strict `>` breaks score ties by smaller nodeId.
            if (load == 0L || (cost <= Long.MAX_VALUE - load && load + cost <= cap)) {
                if (bestFitIdx < 0 || s > bestFitScore) {
                    bestFitIdx = j;
                    bestFitScore = s;
                }
            }
            if (minLoadIdx < 0 || load < minLoad || (load == minLoad && s > minLoadScore)) {
                minLoadIdx = j;
                minLoad = load;
                minLoadScore = s;
            }
        }
        return bestFitIdx >= 0 ? bestFitIdx : minLoadIdx;
    }

    @Nullable
    private static FileSplit affinityLeaf(ExternalSplit split) {
        ExternalSplit cur = split;
        while (cur instanceof CoalescedSplit coalesced) {
            cur = coalesced.children().getFirst();
        }
        return cur instanceof FileSplit fileSplit ? fileSplit : null;
    }

    private static long murmur64(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return MurmurHash3.hash128(bytes, 0, bytes.length, 0L, new MurmurHash3.Hash128()).h1;
    }

    private static long mix64(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    private static long saturatingAdd(long a, long b) {
        long sum = a + b;
        return sum < a ? Long.MAX_VALUE : sum;
    }
}
