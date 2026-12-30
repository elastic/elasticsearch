/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.TreeMap;

/**
 * Groups many small {@link ExternalSplit}s into {@link CoalescedSplit}s to reduce scheduling overhead. Uses greedy
 * bin-packing by size when every split reports a known (non-negative) {@code estimatedSizeInBytes()}, and falls back
 * to count-based grouping otherwise. Size packing also caps each bin at {@code maxFilesPerGroup} leaves
 * (default {@link #DEFAULT_MAX_FILES_PER_GROUP}) so a group of tiny files cannot grow unbounded under the
 * byte budget. When either packing yields fewer groups than the caller's {@code minGroupCount} floor, the
 * splits are re-binned to meet that floor so read parallelism is not collapsed onto one schedulable unit.
 * When grouping runs and every split reports a size, packed groups are ordered by
 * {@link #claimCost(ExternalSplit)} so a local slice queue claims the heaviest work first.
 * Node assignment that redistributes those groups must use the same cost; weighing by stored
 * bytes alone treats a many-leaf group as cheap. Unknown-size grouping keeps pack/floor order.
 *
 * <p>This class is the sole owner of the grouping policy: whether a scan is worth coalescing at all
 * ({@link #shouldCoalesce}), how splits are packed, and how the floor is met. Callers supply budgets and the floor;
 * they do not re-implement any part of the decision.
 */
public final class SplitCoalescer {

    public static final long DEFAULT_TARGET_GROUP_SIZE_BYTES = 128 * 1024 * 1024; // 128 MB
    public static final int DEFAULT_TARGET_GROUP_COUNT = 8;
    /**
     * Hard cap on how many leaves a size-packed group may hold. Independent of {@link #COALESCING_THRESHOLD}, which
     * is the minimum split count before grouping is worth doing at all.
     */
    public static final int DEFAULT_MAX_FILES_PER_GROUP = 32;
    /**
     * Virtual per-leaf open cost folded into {@link #claimCost(ExternalSplit)}. A literal 4 MiB heuristic, not
     * derived from the packing knobs, so raising {@link #DEFAULT_MAX_FILES_PER_GROUP} does not silently change
     * claim order or node assignment. Size packing caps file count directly rather than folding this cost into
     * the byte budget.
     */
    static final long DEFAULT_OPEN_COST_BYTES = 4L * 1024 * 1024;
    public static final int COALESCING_THRESHOLD = 32;

    private SplitCoalescer() {}

    /**
     * Work of claiming one split or packed group: stored bytes plus a fixed per-leaf open cost. Claim
     * order and node assignment share this so a many-leaf group of tiny files is not treated as cheaper
     * than a single large file of similar stored size. A {@link CoalescedSplit} counts each direct
     * child as a leaf; any other split counts as one leaf.
     */
    public static long claimCost(ExternalSplit split) {
        if (split == null) {
            throw new IllegalArgumentException("split cannot be null");
        }
        int leaves = split instanceof CoalescedSplit coalesced ? coalesced.children().size() : 1;
        return Math.max(0L, split.estimatedSizeInBytes()) + (long) leaves * DEFAULT_OPEN_COST_BYTES;
    }

    /**
     * Whether a scan holding {@code splitCount} splits is worth grouping at all. This is the single home of that
     * rule — callers ask here rather than comparing against {@link #COALESCING_THRESHOLD} themselves, so the
     * decision cannot drift between this class and the code that drives it.
     */
    public static boolean shouldCoalesce(int splitCount) {
        return splitCount > COALESCING_THRESHOLD;
    }

    /**
     * Whether a split already fills the size budget on its own and therefore stays a standalone group rather than
     * being packed with others. Shared by {@link #packBySize} and {@link #floorGroups} so the two agree by
     * construction: {@link #floorGroups} reserves one group per standalone split and spreads the rest across what
     * is left, which only leaves room for the remainder because {@link #packBySize} gave those same splits their
     * own bin. If the two predicates diverged, the floor could be asked for more groups than it has splits to fill.
     */
    private static boolean isStandalone(ExternalSplit split, long targetGroupSizeBytes) {
        return split.estimatedSizeInBytes() >= targetGroupSizeBytes;
    }

    /**
     * Coalesces with the default size and count budgets and no minimum group floor; equivalent to
     * {@link #coalesce(List, long, int, int)} with {@code minGroupCount=1}.
     */
    public static List<ExternalSplit> coalesce(List<ExternalSplit> splits) {
        return coalesce(splits, DEFAULT_TARGET_GROUP_SIZE_BYTES, DEFAULT_TARGET_GROUP_COUNT);
    }

    /**
     * Coalesces with the given size and count budgets and no minimum group floor; equivalent to
     * {@link #coalesce(List, long, int, int)} with {@code minGroupCount=1}.
     */
    public static List<ExternalSplit> coalesce(List<ExternalSplit> splits, long targetGroupSizeBytes, int targetGroupCount) {
        return coalesce(splits, targetGroupSizeBytes, targetGroupCount, 1);
    }

    /**
     * Coalesces with the default size and count budgets and a floor of {@code minGroupCount} groups (clamped to
     * the number of input splits), so a scan over many small files keeps at least that many schedulable units.
     */
    public static List<ExternalSplit> coalesce(List<ExternalSplit> splits, int minGroupCount) {
        return coalesce(splits, DEFAULT_TARGET_GROUP_SIZE_BYTES, DEFAULT_TARGET_GROUP_COUNT, minGroupCount);
    }

    /**
     * Coalesces with the default size and count budgets, a floor of {@code minGroupCount} groups, and
     * affinity-bucketed packing keyed by HRW owner node id from {@code affinityNodeIds}. Packing and
     * floor re-binning happen strictly within each node-id bucket so every child of a
     * {@link CoalescedSplit} shares one preferred owner.
     *
     * <p>The coalescer's {@code affinityNodeIds} may differ from the distribution node set (for
     * example, when the paged first page distributes over {@code readyWorkers}, a subset of eligible
     * nodes). Keying buckets by {@code DiscoveryNode.getId()} rather than list index lets placement
     * degrade gracefully when those sets differ.
     */
    public static List<ExternalSplit> coalesce(List<ExternalSplit> splits, int minGroupCount, List<String> affinityNodeIds) {
        return coalesce(
            splits,
            DEFAULT_TARGET_GROUP_SIZE_BYTES,
            DEFAULT_TARGET_GROUP_COUNT,
            minGroupCount,
            DEFAULT_MAX_FILES_PER_GROUP,
            affinityNodeIds
        );
    }

    /**
     * Coalesces with a floor of {@code minGroupCount} on the number of produced groups, clamped to the number of
     * input splits, and {@link #DEFAULT_MAX_FILES_PER_GROUP} as the per-group file cap.
     */
    public static List<ExternalSplit> coalesce(
        List<ExternalSplit> splits,
        long targetGroupSizeBytes,
        int targetGroupCount,
        int minGroupCount
    ) {
        return coalesce(splits, targetGroupSizeBytes, targetGroupCount, minGroupCount, DEFAULT_MAX_FILES_PER_GROUP, List.of());
    }

    /**
     * Coalesces with a floor of {@code minGroupCount} on the number of produced groups, clamped to the number of
     * input splits. A scan over many small files therefore stays spread across at least
     * {@code min(splitCount, minGroupCount)} independently schedulable units, so read concurrency is not collapsed
     * to a single unit when tiny files would otherwise bin-pack into one group. The size budget still raises the
     * group count above the floor when the data needs more bins to stay under {@code targetGroupSizeBytes} or
     * {@code maxFilesPerGroup}. The floor only ever adds groups: it re-spreads into more bins and does not
     * consult {@code maxFilesPerGroup}. Size packing with the file cap already emitted at least
     * {@code ceil(leaves / maxFilesPerGroup)} bins, so a higher floor cannot concentrate more leaves per
     * group than the cap allowed. {@code maxFilesPerGroup} applies only to size packing — count-based
     * grouping (unknown sizes) ignores it. When grouping runs and every split reports a size, groups are
     * returned in descending {@link #claimCost(ExternalSplit)} order, which is the order a local slice
     * queue claims. Weighted node assignment uses the same cost so a many-leaf group is not treated as
     * cheap work. Unknown-size grouping keeps pack/floor order. Below {@link #COALESCING_THRESHOLD}
     * the input order is preserved.
     *
     * <p>The returned list is always the coalescer's own, never {@code splits} itself, including when the input is
     * too small to be worth grouping. Callers replace the contents of the list they passed in, so handing theirs
     * back would make them clear the list they are copying from and silently empty the scan.
     */
    public static List<ExternalSplit> coalesce(
        List<ExternalSplit> splits,
        long targetGroupSizeBytes,
        int targetGroupCount,
        int minGroupCount,
        int maxFilesPerGroup
    ) {
        return coalesce(splits, targetGroupSizeBytes, targetGroupCount, minGroupCount, maxFilesPerGroup, List.of());
    }

    /**
     * Coalesces with optional affinity-bucketed packing keyed by HRW owner node id. When
     * {@code affinityNodeIds} is empty, packs across all splits together (existing behavior).
     */
    public static List<ExternalSplit> coalesce(
        List<ExternalSplit> splits,
        long targetGroupSizeBytes,
        int targetGroupCount,
        int minGroupCount,
        int maxFilesPerGroup,
        List<String> affinityNodeIds
    ) {
        if (splits == null) {
            throw new IllegalArgumentException("splits cannot be null");
        }
        if (targetGroupCount <= 0) {
            throw new IllegalArgumentException("targetGroupCount must be positive, got: " + targetGroupCount);
        }
        if (targetGroupSizeBytes <= 0) {
            throw new IllegalArgumentException("targetGroupSizeBytes must be positive, got: " + targetGroupSizeBytes);
        }
        if (minGroupCount < 1) {
            throw new IllegalArgumentException("minGroupCount must be positive, got: " + minGroupCount);
        }
        if (maxFilesPerGroup < 1) {
            throw new IllegalArgumentException("maxFilesPerGroup must be positive, got: " + maxFilesPerGroup);
        }
        if (affinityNodeIds == null) {
            throw new IllegalArgumentException("affinityNodeIds cannot be null");
        }
        if (shouldCoalesce(splits.size()) == false) {
            return new ArrayList<>(splits);
        }

        boolean allHaveSize = true;
        for (ExternalSplit split : splits) {
            if (split.estimatedSizeInBytes() < 0) {
                allHaveSize = false;
                break;
            }
        }

        int targetGroups = Math.min(splits.size(), minGroupCount);
        List<List<ExternalSplit>> bins;
        if (affinityNodeIds.isEmpty()) {
            bins = allHaveSize ? packBySize(splits, targetGroupSizeBytes, maxFilesPerGroup) : packByCount(splits, targetGroupCount);
            if (bins.size() < targetGroups) {
                bins = floorGroups(splits, targetGroups, targetGroupSizeBytes, allHaveSize);
            }
        } else {
            bins = packByAffinityBucket(
                splits,
                targetGroupSizeBytes,
                targetGroupCount,
                targetGroups,
                maxFilesPerGroup,
                allHaveSize,
                affinityNodeIds
            );
        }
        List<ExternalSplit> result = buildResult(bins);
        // Unknown-size bins have no stored bytes to rank; keep pack/floor order.
        if (allHaveSize) {
            result = sortByClaimCost(result);
        }
        return result;
    }

    /**
     * Groups splits by HRW owner node id (never list index) and bin-packs strictly within each
     * bucket so every child in a {@link CoalescedSplit} shares one preferred owner. Splits without
     * a file-granule affinity key are packed in their own separate bucket.
     */
    private static List<List<ExternalSplit>> packByAffinityBucket(
        List<ExternalSplit> splits,
        long targetGroupSizeBytes,
        int targetGroupCount,
        int targetGroups,
        int maxFilesPerGroup,
        boolean allHaveSize,
        List<String> affinityNodeIds
    ) {
        String[] sortedIds = affinityNodeIds.toArray(String[]::new);
        Arrays.sort(sortedIds);
        long[] sortedHashes = new long[sortedIds.length];
        for (int i = 0; i < sortedIds.length; i++) {
            sortedHashes[i] = RendezvousSplitAssigner.nodeHash(sortedIds[i]);
        }
        Map<String, List<ExternalSplit>> buckets = new TreeMap<>();
        List<ExternalSplit> noAffinity = null;
        for (ExternalSplit split : splits) {
            int ownerIdx = RendezvousSplitAssigner.preferredNodeIndex(split, sortedHashes);
            if (ownerIdx < 0) {
                if (noAffinity == null) {
                    noAffinity = new ArrayList<>();
                }
                noAffinity.add(split);
            } else {
                buckets.computeIfAbsent(sortedIds[ownerIdx], ignored -> new ArrayList<>()).add(split);
            }
        }

        List<List<ExternalSplit>> orderedBuckets = new ArrayList<>(buckets.values());
        if (noAffinity != null) {
            orderedBuckets.add(noAffinity);
        }

        int bucketCount = orderedBuckets.size();
        List<List<List<ExternalSplit>>> bucketBins = new ArrayList<>(bucketCount);
        int totalBins = 0;
        int totalSplits = splits.size();
        for (List<ExternalSplit> bucket : orderedBuckets) {
            int bucketTargetCount = Math.max(1, (int) Math.round((double) targetGroupCount * bucket.size() / totalSplits));
            List<List<ExternalSplit>> packed = allHaveSize
                ? packBySize(bucket, targetGroupSizeBytes, maxFilesPerGroup)
                : packByCount(bucket, bucketTargetCount);
            bucketBins.add(packed);
            totalBins += packed.size();
        }

        if (totalBins < targetGroups) {
            // Re-bin strictly within buckets so the floor is met without mixing owners.
            int[] targetPerBucket = new int[bucketCount];
            for (int i = 0; i < bucketCount; i++) {
                targetPerBucket[i] = bucketBins.get(i).size();
            }
            int remaining = targetGroups - totalBins;
            while (remaining > 0) {
                int bestBucket = -1;
                double bestRatio = -1.0;
                for (int i = 0; i < bucketCount; i++) {
                    int maxGroups = orderedBuckets.get(i).size();
                    if (targetPerBucket[i] < maxGroups) {
                        double ratio = (double) maxGroups / targetPerBucket[i];
                        if (ratio > bestRatio) {
                            bestRatio = ratio;
                            bestBucket = i;
                        }
                    }
                }
                if (bestBucket < 0) {
                    break;
                }
                targetPerBucket[bestBucket]++;
                remaining--;
            }
            for (int i = 0; i < bucketCount; i++) {
                if (targetPerBucket[i] > bucketBins.get(i).size()) {
                    bucketBins.set(i, floorGroups(orderedBuckets.get(i), targetPerBucket[i], targetGroupSizeBytes, allHaveSize));
                }
            }
        }

        List<List<ExternalSplit>> result = new ArrayList<>(Math.max(totalBins, targetGroups));
        for (List<List<ExternalSplit>> packed : bucketBins) {
            result.addAll(packed);
        }
        return result;
    }

    private static List<List<ExternalSplit>> packBySize(List<ExternalSplit> splits, long targetGroupSizeBytes, int maxFilesPerGroup) {
        List<ExternalSplit> sorted = new ArrayList<>(splits);
        sorted.sort(Comparator.comparingLong(ExternalSplit::estimatedSizeInBytes).reversed());

        List<List<ExternalSplit>> bins = new ArrayList<>();
        List<Long> binSizes = new ArrayList<>();
        List<Integer> openBins = new ArrayList<>();

        for (ExternalSplit split : sorted) {
            long size = split.estimatedSizeInBytes();
            if (isStandalone(split, targetGroupSizeBytes)) {
                bins.add(new ArrayList<>(List.of(split)));
                binSizes.add(size);
                // Oversized bins cannot accept another non-negative leaf. Exact-budget bins stay open for
                // zero-size files until they hit the file cap.
                if (size == targetGroupSizeBytes && maxFilesPerGroup > 1) {
                    openBins.add(bins.size() - 1);
                }
                continue;
            }

            int bestBin = -1;
            int bestOpenPos = -1;
            long bestRemaining = Long.MAX_VALUE;
            for (int oi = 0; oi < openBins.size(); oi++) {
                int i = openBins.get(oi);
                long remaining = targetGroupSizeBytes - binSizes.get(i);
                if (remaining >= size && remaining < bestRemaining) {
                    bestBin = i;
                    bestOpenPos = oi;
                    bestRemaining = remaining;
                }
            }

            if (bestBin >= 0) {
                List<ExternalSplit> bin = bins.get(bestBin);
                bin.add(split);
                binSizes.set(bestBin, binSizes.get(bestBin) + size);
                if (bin.size() >= maxFilesPerGroup) {
                    openBins.remove(bestOpenPos);
                }
            } else {
                bins.add(new ArrayList<>(List.of(split)));
                binSizes.add(size);
                if (maxFilesPerGroup > 1) {
                    openBins.add(bins.size() - 1);
                }
            }
        }

        return bins;
    }

    private static List<ExternalSplit> sortByClaimCost(List<ExternalSplit> groups) {
        int n = groups.size();
        Integer[] order = new Integer[n];
        long[] costs = new long[n];
        for (int i = 0; i < n; i++) {
            order[i] = i;
            costs[i] = claimCost(groups.get(i));
        }
        Arrays.sort(order, Comparator.comparingLong((Integer i) -> costs[i]).reversed());
        List<ExternalSplit> sorted = new ArrayList<>(n);
        for (int i : order) {
            sorted.add(groups.get(i));
        }
        return sorted;
    }

    private static List<List<ExternalSplit>> packByCount(List<ExternalSplit> splits, int targetGroupCount) {
        int groupSize = Math.max(1, (splits.size() + targetGroupCount - 1) / targetGroupCount);
        List<List<ExternalSplit>> bins = new ArrayList<>();

        for (int i = 0; i < splits.size(); i += groupSize) {
            int end = Math.min(i + groupSize, splits.size());
            bins.add(new ArrayList<>(splits.subList(i, end)));
        }

        return bins;
    }

    /**
     * Re-bins the splits into exactly {@code targetGroups} groups when the size/count packing produced fewer,
     * so the number of schedulable units meets the read-parallelism floor. When sizes are known, splits at or
     * above the size budget stay standalone and the rest are spread across the leftover groups balanced by leaf
     * count with the size budget as a cap, which shares the per-file open cost evenly without a straggler group.
     * When sizes are unknown, all splits are spread by leaf count.
     */
    private static List<List<ExternalSplit>> floorGroups(
        List<ExternalSplit> splits,
        int targetGroups,
        long targetGroupSizeBytes,
        boolean allHaveSize
    ) {
        List<List<ExternalSplit>> groups = new ArrayList<>(targetGroups);
        List<ExternalSplit> small = new ArrayList<>(splits.size());
        if (allHaveSize) {
            for (ExternalSplit split : splits) {
                if (isStandalone(split, targetGroupSizeBytes)) {
                    groups.add(new ArrayList<>(List.of(split)));
                } else {
                    small.add(split);
                }
            }
        } else {
            small.addAll(splits);
        }

        int smallGroups = targetGroups - groups.size();
        groups.addAll(spreadLeastLoaded(small, smallGroups, allHaveSize, targetGroupSizeBytes));
        return groups;
    }

    /**
     * Distributes {@code leaves} across exactly {@code groupCount} groups. The largest leaves seed the groups
     * one-per-group, then each remaining leaf goes to the group holding the fewest leaves, so groups stay balanced
     * by count and the per-file open cost (which dominates many-small-file scans) is spread evenly rather than
     * concentrated in one group. Byte load only breaks ties between groups with an equal leaf count, and a group
     * that has already reached {@code targetGroupSizeBytes} is skipped while any other group still has room, so a
     * group is never grown past the size budget while a lighter group is available. Seeding the groups up front
     * guarantees {@code groupCount} non-empty groups even when several leaves report a zero (or unknown) size.
     * When {@code bySize} is false the leaves have no known size, so the budget and byte tie-break do not apply and
     * leaves are spread purely by count.
     *
     * <p>Precondition: {@code 1 <= groupCount <= leaves.size()}, guaranteed by {@link #floorGroups} because
     * {@link #isStandalone} splits off exactly the groups {@link #packBySize} had already given their own bin.
     * Violating it throws: {@code groupCount > leaves.size()} runs the seed phase off the end of the list
     * ({@link IndexOutOfBoundsException}), and {@code groupCount < 1} with leaves left to place is rejected by the
     * priority queue's capacity ({@link IllegalArgumentException}).
     */
    private static List<List<ExternalSplit>> spreadLeastLoaded(
        List<ExternalSplit> leaves,
        int groupCount,
        boolean bySize,
        long targetGroupSizeBytes
    ) {
        List<ExternalSplit> sorted = new ArrayList<>(leaves);
        if (bySize) {
            sorted.sort(Comparator.comparingLong(ExternalSplit::estimatedSizeInBytes).reversed());
        }

        List<List<ExternalSplit>> groups = new ArrayList<>(groupCount);
        long[] loads = new long[groupCount];
        int[] leafCounts = new int[groupCount];
        for (int i = 0; i < groupCount; i++) {
            ExternalSplit leaf = sorted.get(i);
            List<ExternalSplit> group = new ArrayList<>();
            group.add(leaf);
            groups.add(group);
            loads[i] = bySize ? leaf.estimatedSizeInBytes() : 1;
            leafCounts[i] = 1;
        }

        if (sorted.size() > groupCount) {
            PriorityQueue<Integer> pq = new PriorityQueue<>(
                groupCount,
                (a, b) -> compareGroups(leafCounts, loads, a, b, bySize, targetGroupSizeBytes)
            );
            for (int i = 0; i < groupCount; i++) {
                pq.offer(i);
            }
            for (int i = groupCount; i < sorted.size(); i++) {
                ExternalSplit leaf = sorted.get(i);
                int target = pq.poll();
                groups.get(target).add(leaf);
                leafCounts[target]++;
                loads[target] += bySize ? leaf.estimatedSizeInBytes() : 1;
                pq.offer(target);
            }
        }
        return groups;
    }

    /**
     * Three-way comparator for group selection: returns negative when {@code a} is a better target than {@code b},
     * positive when {@code b} is better, zero when equal priority. A group still under the size budget is preferred
     * over one that has reached it, so no group grows past the budget while another has room. Among groups on the
     * same side of the budget, the one holding fewer leaves wins (count balance), and byte load only separates
     * groups with an equal leaf count. Budget and byte load are ignored when {@code bySize} is false.
     */
    private static int compareGroups(int[] leafCounts, long[] loads, int a, int b, boolean bySize, long targetGroupSizeBytes) {
        if (bySize) {
            boolean aHasRoom = loads[a] < targetGroupSizeBytes;
            boolean bHasRoom = loads[b] < targetGroupSizeBytes;
            if (aHasRoom != bHasRoom) {
                return aHasRoom ? -1 : 1;
            }
        }
        int countDiff = Integer.compare(leafCounts[a], leafCounts[b]);
        if (countDiff != 0) {
            return countDiff;
        }
        return bySize ? Long.compare(loads[a], loads[b]) : 0;
    }

    private static List<ExternalSplit> buildResult(List<List<ExternalSplit>> bins) {
        List<ExternalSplit> result = new ArrayList<>(bins.size());
        for (List<ExternalSplit> bin : bins) {
            if (bin.size() == 1) {
                result.add(bin.get(0));
            } else {
                result.add(new CoalescedSplit(bin.get(0).sourceType(), bin));
            }
        }
        return result;
    }
}
