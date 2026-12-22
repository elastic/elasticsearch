/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.elasticsearch.cluster.node.DiscoveryNodeRole.DATA_HOT_NODE_ROLE;

public class RendezvousSplitAssignerTests extends ESTestCase {

    public void testNodeListShuffleInvariance() {
        List<DiscoveryNode> nodes = createNodes(5);
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            splits.add(fileSplit("s3://bucket/data/part-" + i + ".parquet", 0L, 1_000_000L + (i * 13_337L)));
        }
        Map<String, String> baseline = ownerByFile(RendezvousSplitAssigner.assign(splits, nodes, true));
        assertEquals(64, baseline.size());

        Random rng = random();
        for (int trial = 0; trial < 20; trial++) {
            List<DiscoveryNode> shuffled = new ArrayList<>(nodes);
            Collections.shuffle(shuffled, rng);
            Map<String, String> actual = ownerByFile(RendezvousSplitAssigner.assign(splits, shuffled, true));
            assertEquals("shuffle trial " + trial + " must produce identical placement", baseline, actual);
        }
    }

    public void testEqualSplitsExactBalance() {
        List<DiscoveryNode> nodes = createNodes(3);
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            splits.add(fileSplit("s3://bucket/eq/file-" + i + ".parquet", 0L, 1024L));
        }

        Map<String, List<ExternalSplit>> assignments = RendezvousSplitAssigner.assign(splits, nodes, true);
        for (List<ExternalSplit> assigned : assignments.values()) {
            assertEquals(2, assigned.size());
        }
    }

    public void testUnknownSizeSmallCountsExactBalance() {
        List<DiscoveryNode> nodes = createNodes(3);
        assertEquals(1, RendezvousSplitAssigner.unknownSizeCap(3, 3));
        assertEquals(2, RendezvousSplitAssigner.unknownSizeCap(6, 3));
        assertEquals(343, RendezvousSplitAssigner.unknownSizeCap(1000, 3));

        List<ExternalSplit> threeSplits = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            threeSplits.add(fileSplit("s3://bucket/u3/file-" + i + ".parquet", 0L, -1L));
        }
        Map<String, List<ExternalSplit>> threeAssigned = RendezvousSplitAssigner.assign(threeSplits, nodes, false);
        for (List<ExternalSplit> assigned : threeAssigned.values()) {
            assertEquals("3 unknown-size splits on 3 nodes must be 1/1/1", 1, assigned.size());
        }

        List<ExternalSplit> sixSplits = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            sixSplits.add(fileSplit("s3://bucket/u6/file-" + i + ".parquet", 0L, -1L));
        }
        Map<String, List<ExternalSplit>> sixAssigned = RendezvousSplitAssigner.assign(sixSplits, nodes, false);
        for (List<ExternalSplit> assigned : sixAssigned.values()) {
            assertEquals("6 unknown-size splits on 3 nodes must be 2/2/2", 2, assigned.size());
        }

        // Shuffling unknown-size input splits must yield identical node ownership (input-order independence).
        Map<String, String> baseline = ownerByFile(sixAssigned);
        List<ExternalSplit> shuffled = new ArrayList<>(sixSplits);
        Collections.shuffle(shuffled, random());
        assertEquals(baseline, ownerByFile(RendezvousSplitAssigner.assign(shuffled, nodes, false)));
    }

    public void testCoalescedPrunedSubsetLocality() {
        List<DiscoveryNode> nodes = createNodes(4);
        List<String> nodeIds = nodes.stream().map(DiscoveryNode::getId).toList();
        List<ExternalSplit> allFiles = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            allFiles.add(fileSplit("s3://bucket/ds/part-" + i + ".parquet", 0L, 4L * 1024 * 1024));
        }

        // Realistic 4-node floor (task_concurrency=8 * 4 nodes = 32).
        List<ExternalSplit> bucketed = SplitCoalescer.coalesce(allFiles, 32, nodeIds);
        List<ExternalSplit> unbucketed = SplitCoalescer.coalesce(allFiles, 32);
        Map<String, String> bucketedOwners = ownerByFile(RendezvousSplitAssigner.assign(bucketed, nodes, true));
        Map<String, String> unbucketedOwners = ownerByFile(RendezvousSplitAssigner.assign(unbucketed, nodes, true));
        assertEquals(100, bucketedOwners.size());
        assertEquals(100, unbucketedOwners.size());

        // Every file inside a coalesced group shares one HRW owner, so full placement matches uncoalesced HRW.
        Map<String, String> fullUncoalescedOwners = ownerByFile(RendezvousSplitAssigner.assign(allFiles, nodes, true));
        int fullMatches = 0;
        for (var entry : fullUncoalescedOwners.entrySet()) {
            if (entry.getValue().equals(bucketedOwners.get(entry.getKey()))) {
                fullMatches++;
            }
        }
        double fullMatchRate = (double) fullMatches / allFiles.size();
        assertTrue("affinity-bucketed coalescing must preserve >= 0.75 of full-scan owners, got " + fullMatchRate, fullMatchRate >= 0.75);

        // Compare 30-file pruned subset (uncoalesced, <= 32) against bucketed vs unbucketed coalesced full scan.
        Random rng = random();
        double bucketedLocality = 0.0;
        double unbucketedLocality = 0.0;
        int trials = 200;
        for (int t = 0; t < trials; t++) {
            List<ExternalSplit> copy = new ArrayList<>(allFiles);
            Collections.shuffle(copy, rng);
            List<ExternalSplit> subset = copy.subList(0, 30);
            Map<String, String> subsetOwners = ownerByFile(RendezvousSplitAssigner.assign(subset, nodes, true));
            int bHits = 0;
            int uHits = 0;
            for (var entry : subsetOwners.entrySet()) {
                if (entry.getValue().equals(bucketedOwners.get(entry.getKey()))) {
                    bHits++;
                }
                if (entry.getValue().equals(unbucketedOwners.get(entry.getKey()))) {
                    uHits++;
                }
            }
            bucketedLocality += bHits / 30.0;
            unbucketedLocality += uHits / 30.0;
        }
        double avgBucketed = bucketedLocality / trials;
        double avgUnbucketed = unbucketedLocality / trials;
        assertTrue(
            "expected bucketed coalesced pruned-subset locality >= 0.75 (unbucketed=" + avgUnbucketed + "), got " + avgBucketed,
            avgBucketed >= 0.75
        );
        assertTrue(
            "bucketed coalescing must substantially beat unbucketed (" + avgBucketed + " vs " + avgUnbucketed + ")",
            avgBucketed > avgUnbucketed + 0.15
        );
    }

    public void testNodeChurnStability() {
        List<DiscoveryNode> nodes = createNodes(5);
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            splits.add(fileSplit("s3://bucket/churn/part-" + i + ".parquet", 0L, 2L * 1024 * 1024));
        }
        Map<String, String> before = ownerByFile(RendezvousSplitAssigner.assign(splits, nodes, true));

        List<DiscoveryNode> afterNodes = nodes.subList(0, 4);
        Map<String, String> after = ownerByFile(RendezvousSplitAssigner.assign(splits, afterNodes, true));

        int stayed = 0;
        for (var entry : before.entrySet()) {
            if (entry.getValue().equals(after.get(entry.getKey()))) {
                stayed++;
            }
        }
        double fraction = (double) stayed / splits.size();
        // 1 - 1/N - 0.03 = 0.77 for N=5; assert >= 0.70 to allow discrete spill rounding.
        assertTrue("expected >= 0.70 of splits to remain on original node after removing 1/5, got " + fraction, fraction >= 0.70);
    }

    public void testGiantSingleFileSpreadsByGranuleAndSmallFilePinsToOneNode() {
        List<DiscoveryNode> nodes = createNodes(4);
        long splitSize = (14_800L * 1024 * 1024) / 226;
        List<ExternalSplit> giantSplits = new ArrayList<>();
        for (int i = 0; i < 226; i++) {
            giantSplits.add(fileSplit("s3://bucket/hits.parquet", i * splitSize, splitSize));
        }
        Map<String, List<ExternalSplit>> giantAssigned = RendezvousSplitAssigner.assign(giantSplits, nodes, true);
        long maxLoad = 0;
        long totalLoad = 0;
        for (List<ExternalSplit> assigned : giantAssigned.values()) {
            long nodeLoad = 0;
            for (ExternalSplit s : assigned) {
                nodeLoad += SplitCoalescer.claimCost(s);
            }
            maxLoad = Math.max(maxLoad, nodeLoad);
            totalLoad += nodeLoad;
        }
        double avgLoad = (double) totalLoad / nodes.size();
        assertTrue("giant file slowest node must be <= 1.05x avg, got " + (maxLoad / avgLoad), maxLoad <= avgLoad * 1.05 + 1.0);

        // Multi-file dataset with 4 splits per <= 256 MiB file: every split of each file shares granule 0.
        List<ExternalSplit> smallFileSplits = new ArrayList<>();
        for (int f = 0; f < 16; f++) {
            for (int i = 0; i < 4; i++) {
                smallFileSplits.add(fileSplit("s3://bucket/small-" + f + ".parquet", i * 16L * 1024 * 1024, 16L * 1024 * 1024));
            }
        }
        Map<String, String> smallOwners = ownerByFile(RendezvousSplitAssigner.assign(smallFileSplits, nodes, true));
        int pinnedFiles = 0;
        for (int f = 0; f < 16; f++) {
            Set<String> fileOwners = new HashSet<>();
            for (int i = 0; i < 4; i++) {
                fileOwners.add(smallOwners.get("s3://bucket/small-" + f + ".parquet@" + (i * 16L * 1024 * 1024)));
            }
            if (fileOwners.size() == 1) {
                pinnedFiles++;
            }
        }
        // Almost every file pins all 4 splits to 1 node (only bounded-load cap edge splits can spill).
        assertTrue("expected >= 12 of 16 small multi-split files pinned to 1 node, got " + pinnedFiles, pinnedFiles >= 12);
    }

    public void testExtremeSizeSkewPlacesGiantSplitAlone() {
        List<DiscoveryNode> nodes = createNodes(4);
        List<ExternalSplit> splits = new ArrayList<>();
        FileSplit giant = fileSplit("s3://bucket/skew/giant.parquet", 0L, 10L * 1024 * 1024 * 1024);
        splits.add(giant);
        for (int i = 0; i < 99; i++) {
            splits.add(fileSplit("s3://bucket/skew/small-" + i + ".parquet", 0L, 1024L * 1024));
        }

        Map<String, List<ExternalSplit>> assigned = RendezvousSplitAssigner.assign(splits, nodes, true);
        String giantNode = null;
        for (var entry : assigned.entrySet()) {
            if (entry.getValue().contains(giant)) {
                giantNode = entry.getKey();
                assertEquals("giant split must occupy an empty node without small splits piling on", 1, entry.getValue().size());
            } else {
                assertFalse("small splits must spread across the remaining nodes", entry.getValue().isEmpty());
            }
        }
        assertNotNull(giantNode);
    }

    public void testPropertyRandomSizesAndNodeShuffles() {
        Random rng = random();
        int nodeCount = 2 + rng.nextInt(7);
        List<DiscoveryNode> nodes = createNodes(nodeCount);
        int splitCount = 1 + rng.nextInt(150);
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < splitCount; i++) {
            splits.add(fileSplit("s3://bucket/prop/f-" + i + ".parquet", rng.nextInt(4) * 64L * 1024 * 1024, 1 + rng.nextInt(50_000_000)));
        }

        Map<String, List<ExternalSplit>> baseline = RendezvousSplitAssigner.assign(splits, nodes, true);
        int total = 0;
        for (List<ExternalSplit> list : baseline.values()) {
            total += list.size();
        }
        assertEquals("every split must be assigned exactly once", splitCount, total);

        for (int trial = 0; trial < 10; trial++) {
            List<DiscoveryNode> shuffled = new ArrayList<>(nodes);
            Collections.shuffle(shuffled, rng);
            Map<String, List<ExternalSplit>> next = RendezvousSplitAssigner.assign(splits, shuffled, true);
            assertEquals("shuffled node list must yield identical map keys and entries", baseline, next);
        }
    }

    public void testPreferredNodeIndexMatchesPreferredNodeId() {
        Random rng = random();
        assertEquals(-1, RendezvousSplitAssigner.preferredNodeIndex(fileSplit("s3://bucket/a.parquet", 0L, 100L), new long[0]));
        ExternalSplit nonFile = new ExternalSplit() {
            @Override
            public String sourceType() {
                return "other";
            }

            @Override
            public String getWriteableName() {
                return "other";
            }

            @Override
            public void writeTo(StreamOutput out) throws IOException {
                throw new UnsupportedOperationException();
            }
        };
        assertEquals(-1, RendezvousSplitAssigner.preferredNodeIndex(nonFile, new long[] { RendezvousSplitAssigner.nodeHash("node-0") }));
        assertFalse(RendezvousSplitAssigner.isPreferredOwner(nonFile, 0, new long[] { RendezvousSplitAssigner.nodeHash("node-0") }));
        assertFalse(RendezvousSplitAssigner.isPreferredOwner(nonFile, -1, new long[] { RendezvousSplitAssigner.nodeHash("node-0") }));

        for (int trial = 0; trial < 20; trial++) {
            int nodeCount = 1 + rng.nextInt(7);
            List<String> nodeIds = new ArrayList<>(nodeCount);
            for (int i = 0; i < nodeCount; i++) {
                nodeIds.add("node-" + trial + "-" + i);
            }
            String[] sortedIds = nodeIds.toArray(String[]::new);
            Arrays.sort(sortedIds);
            long[] sortedHashes = new long[sortedIds.length];
            for (int i = 0; i < sortedIds.length; i++) {
                sortedHashes[i] = RendezvousSplitAssigner.nodeHash(sortedIds[i]);
            }
            Collections.shuffle(nodeIds, rng);

            for (int s = 0; s < 32; s++) {
                FileSplit split = fileSplit("s3://bucket/eq/t" + trial + "-f" + s + ".parquet", rng.nextInt(4) * 64L * 1024 * 1024, 1024L);
                String expected = RendezvousSplitAssigner.preferredNodeId(split, nodeIds);
                int idx = RendezvousSplitAssigner.preferredNodeIndex(split, sortedHashes);
                assertTrue("expected valid owner index, got " + idx, idx >= 0 && idx < sortedIds.length);
                assertEquals(expected, sortedIds[idx]);
                for (int i = 0; i < sortedIds.length; i++) {
                    assertEquals(i == idx, RendezvousSplitAssigner.isPreferredOwner(split, i, sortedHashes));
                }
            }
        }
    }

    private static Map<String, String> ownerByFile(Map<String, List<ExternalSplit>> assignments) {
        Map<String, String> owners = new HashMap<>();
        for (var entry : assignments.entrySet()) {
            for (ExternalSplit split : entry.getValue()) {
                recordLeaves(split, entry.getKey(), owners);
            }
        }
        return owners;
    }

    private static void recordLeaves(ExternalSplit split, String nodeId, Map<String, String> owners) {
        if (split instanceof CoalescedSplit coalesced) {
            for (ExternalSplit child : coalesced.children()) {
                recordLeaves(child, nodeId, owners);
            }
        } else if (split instanceof FileSplit fs) {
            owners.put(fs.path().toString() + "@" + fs.offset(), nodeId);
        }
    }

    private static FileSplit fileSplit(String uri, long offset, long length) {
        return new FileSplit("parquet", StoragePath.of(uri), offset, length, ".parquet", Map.of(), Map.of());
    }

    private static List<DiscoveryNode> createNodes(int count) {
        List<DiscoveryNode> nodes = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            nodes.add(DiscoveryNodeUtils.builder("node-" + i).roles(Set.of(DATA_HOT_NODE_ROLE)).build());
        }
        return nodes;
    }
}
