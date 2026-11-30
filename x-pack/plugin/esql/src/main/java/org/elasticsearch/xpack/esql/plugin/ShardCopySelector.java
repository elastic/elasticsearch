/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.function.Function;

/**
 * Picks the copy each shard of a query is read from, so that the node that reads the most shards reads as few as possible. The
 * query has read its shards once the slowest node is done, so the busiest node decides how long that takes.
 * <p>
 * The copies come ranked by adaptive replica selection. That ranking alone can put most shards on one node: it uses statistics
 * that only {@code _search} responses update, and it puts a node without statistics before all others. So the ranking only
 * breaks ties here.
 * <p>
 * First the shards pick their copies one by one, in their order. Each picks the copy on the node with the fewest shards so far,
 * and the first copy listed on a tie. That order can leave one node with two shards more than another node that could have taken
 * one of them. So then shards move along chains: a shard moves off a node with the most shards to another of its copies, a shard
 * of that node moves on in the same way, and the last one moves to a node that has at least two shards fewer than the first. The
 * moves stop when no such chain is left. Without a limit on the nodes, no other choice of copies then has fewer shards on its
 * busiest node.
 */
final class ShardCopySelector {
    /** Marks a node that no chain of the current search has reached. */
    private static final int NOT_REACHED = -2;
    /** Marks a node a chain starts from: a node with the most shards. */
    private static final int CHAIN_START = -1;

    /** The nodes each shard can be read on, in order of preference, as indices of {@link #shardsOfNode}. */
    private final int[][] copies;
    private final int maxNodes;
    /** The node each shard goes to, or -1 if none can take it. */
    private final int[] nodeOfShard;
    private final List<List<Integer>> shardsOfNode;
    /** The number of nodes with at least one shard. */
    private int usedNodes;

    private ShardCopySelector(int[][] copies, int nodeCount, int maxNodes) {
        this.copies = copies;
        this.maxNodes = maxNodes;
        this.nodeOfShard = new int[copies.length];
        Arrays.fill(nodeOfShard, -1);
        this.shardsOfNode = new ArrayList<>(nodeCount);
        for (int n = 0; n < nodeCount; n++) {
            shardsOfNode.add(new ArrayList<>());
        }
    }

    /**
     * Picks the node each shard is read on.
     *
     * @param shards   the shards, in the order they pick their copies
     * @param copiesOf the nodes a shard can be read on, in order of preference
     * @param maxNodes the most nodes the shards may go to
     * @return the shards each node reads, in the order of {@code shards}, with the nodes in the order of their first shard. A shard
     *         without a node that can take it is left out.
     */
    static <S, N> Map<N, List<S>> select(List<S> shards, Function<S, List<N>> copiesOf, int maxNodes) {
        List<N> nodes = new ArrayList<>();
        Map<N, Integer> nodeIndices = new HashMap<>();
        int[][] copies = new int[shards.size()][];
        for (int s = 0; s < shards.size(); s++) {
            List<N> copiesOfShard = copiesOf.apply(shards.get(s));
            copies[s] = new int[copiesOfShard.size()];
            for (int c = 0; c < copiesOfShard.size(); c++) {
                copies[s][c] = nodeIndices.computeIfAbsent(copiesOfShard.get(c), node -> {
                    nodes.add(node);
                    return nodes.size() - 1;
                });
            }
        }
        ShardCopySelector selector = new ShardCopySelector(copies, nodes.size(), maxNodes);
        selector.pickInOrder();
        selector.moveOffTheBusiestNodes();
        Map<N, List<S>> shardsByNode = new LinkedHashMap<>();
        for (int s = 0; s < shards.size(); s++) {
            int node = selector.nodeOfShard[s];
            if (node >= 0) {
                shardsByNode.computeIfAbsent(nodes.get(node), n -> new ArrayList<>()).add(shards.get(s));
            }
        }
        return shardsByNode;
    }

    private void pickInOrder() {
        for (int s = 0; s < copies.length; s++) {
            int fewest = -1;
            for (int node : copies[s]) {
                if (canTake(node) && (fewest < 0 || load(node) < load(fewest))) {
                    fewest = node;
                }
            }
            if (fewest >= 0) {
                move(s, fewest);
            }
        }
    }

    /**
     * Moves shards along chains until no chain leads from a node with the most shards to a node with at least two fewer. Each
     * chain takes one shard off a busiest node and adds one to the node it ends on. A search finds the shortest chain, from every
     * busiest node at once.
     */
    private void moveOffTheBusiestNodes() {
        // the shard each node reached by a chain gets from the node before it
        int[] movedIn = new int[shardsOfNode.size()];
        Queue<Integer> reached = new ArrayDeque<>();
        while (true) {
            int mostShards = 0;
            for (List<Integer> shards : shardsOfNode) {
                mostShards = Math.max(mostShards, shards.size());
            }
            if (mostShards < 2) {
                return;
            }
            Arrays.fill(movedIn, NOT_REACHED);
            reached.clear();
            for (int node = 0; node < shardsOfNode.size(); node++) {
                if (load(node) == mostShards) {
                    movedIn[node] = CHAIN_START;
                    reached.add(node);
                }
            }
            int chainEnd = -1;
            search: while (reached.isEmpty() == false) {
                int from = reached.poll();
                for (int s : shardsOfNode.get(from)) {
                    for (int to : copies[s]) {
                        if (movedIn[to] != NOT_REACHED || canTake(to) == false) {
                            continue;
                        }
                        movedIn[to] = s;
                        if (load(to) <= mostShards - 2) {
                            chainEnd = to;
                            break search;
                        }
                        reached.add(to);
                    }
                }
            }
            if (chainEnd < 0) {
                return;
            }
            // from the end of the chain back to the busiest node it starts on, each shard takes the place the next one left
            for (int to = chainEnd; movedIn[to] != CHAIN_START;) {
                int shard = movedIn[to];
                int from = nodeOfShard[shard];
                move(shard, to);
                to = from;
            }
        }
    }

    private boolean canTake(int node) {
        return load(node) > 0 || usedNodes < maxNodes;
    }

    private int load(int node) {
        return shardsOfNode.get(node).size();
    }

    private void move(int shard, int to) {
        int from = nodeOfShard[shard];
        if (from >= 0) {
            List<Integer> shardsOfFrom = shardsOfNode.get(from);
            shardsOfFrom.remove(Integer.valueOf(shard));
            if (shardsOfFrom.isEmpty()) {
                usedNodes--;
            }
        }
        List<Integer> shardsOfTo = shardsOfNode.get(to);
        if (shardsOfTo.isEmpty()) {
            usedNodes++;
        }
        shardsOfTo.add(shard);
        nodeOfShard[shard] = to;
    }
}
