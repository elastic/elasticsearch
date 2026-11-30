/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.in;

public class ShardCopySelectorTests extends ESTestCase {

    public void testFirstCopyOnTie() {
        assertThat(select(List.of(List.of("b", "a", "c")), Integer.MAX_VALUE), equalTo(Map.of("b", List.of(0))));
    }

    public void testFewestShardsFirst() {
        assertThat(
            select(List.of(List.of("a"), List.of("a", "b"), List.of("a", "b", "c")), Integer.MAX_VALUE),
            equalTo(Map.of("a", List.of(0), "b", List.of(1), "c", List.of(2)))
        );
    }

    /**
     * Picking in order leaves {@code a} with four shards and {@code b} with two: when shard 5 picks {@code a} on a tie with
     * {@code b}, the shards that can only go to {@code a} or {@code c} have not picked yet. Shard 3 then moves from {@code a} to
     * {@code b}.
     */
    public void testMoveOffTheBusiestNode() {
        List<List<String>> copies = List.of(
            List.of("b", "c"),
            List.of("b", "c"),
            List.of("b", "c"),
            List.of("a", "b"),
            List.of("a", "b"),
            List.of("a", "b"),
            List.of("a", "c"),
            List.of("a", "c"),
            List.of("a", "c")
        );
        assertThat(select(copies, Integer.MAX_VALUE), equalTo(Map.of("a", List.of(4, 5, 8), "b", List.of(0, 2, 3), "c", List.of(1, 6, 7))));
    }

    /**
     * Picking in order leaves {@code a} with three shards and {@code c} with none. No shard of {@code a} has a copy on {@code c},
     * so shard 4 moves from {@code a} to {@code b}, and shard 0 from {@code b} to {@code c}.
     */
    public void testMoveAlongAChain() {
        List<List<String>> copies = List.of(List.of("b", "c"), List.of("a"), List.of("a"), List.of("a", "b"), List.of("a", "b"));
        assertThat(select(copies, Integer.MAX_VALUE), equalTo(Map.of("a", List.of(1, 2), "b", List.of(3, 4), "c", List.of(0))));
    }

    public void testNodesInTheOrderOfTheirFirstShard() {
        var selected = select(List.of(List.of("b"), List.of("a"), List.of("b")), Integer.MAX_VALUE);
        assertThat(List.copyOf(selected.keySet()), contains("b", "a"));
        assertThat(selected.get("b"), contains(0, 2));
    }

    public void testShardWithoutCopiesIsLeftOut() {
        assertThat(select(List.of(List.of(), List.of("a")), Integer.MAX_VALUE), equalTo(Map.of("a", List.of(1))));
    }

    public void testMaxNodes() {
        List<List<String>> copies = List.of(List.of("a", "b", "c"), List.of("a", "b", "c"), List.of("a", "b", "c"), List.of("a", "b", "c"));
        assertThat(select(copies, 2), equalTo(Map.of("a", List.of(0, 2), "b", List.of(1, 3))));
        assertThat(select(copies, 0), equalTo(Map.of()));
    }

    /**
     * A node that the limit keeps out does not end a move either, however many shards the others have.
     */
    public void testMaxNodesHoldsForMoves() {
        assertThat(select(List.of(List.of("a"), List.of("a"), List.of("a", "c")), 1), equalTo(Map.of("a", List.of(0, 1, 2))));
    }

    /**
     * Without a limit on the nodes, every shard with a copy goes to one of its copies, and no other choice of copies has fewer
     * shards on its busiest node.
     */
    public void testNoChoiceHasFewerShardsOnTheBusiestNode() {
        for (int iteration = 0; iteration < 200; iteration++) {
            List<String> nodes = IntStream.range(0, between(1, 4)).mapToObj(n -> "node-" + n).toList();
            List<List<String>> copies = new ArrayList<>();
            for (int s = between(0, 7); s > 0; s--) {
                copies.add(randomSubsetOf(between(0, Math.min(3, nodes.size())), nodes));
            }
            var selected = select(copies, Integer.MAX_VALUE);
            List<Integer> placed = new ArrayList<>();
            for (var entry : selected.entrySet()) {
                for (int shard : entry.getValue()) {
                    assertThat(entry.getKey(), in(copies.get(shard)));
                    placed.add(shard);
                }
            }
            List<Integer> withCopies = IntStream.range(0, copies.size()).filter(s -> copies.get(s).isEmpty() == false).boxed().toList();
            assertThat(placed.stream().sorted().toList(), equalTo(withCopies));
            int busiest = selected.values().stream().mapToInt(List::size).max().orElse(0);
            assertThat(copies.toString(), busiest, equalTo(fewestOnTheBusiestNode(copies, 0, new HashMap<>())));
        }
    }

    public void testNoShards() {
        assertThat(select(List.of(), Integer.MAX_VALUE).entrySet(), empty());
    }

    /**
     * Selects the copies of shards {@code 0} to {@code copies.size() - 1}.
     */
    private static Map<String, List<Integer>> select(List<List<String>> copies, int maxNodes) {
        return ShardCopySelector.select(IntStream.range(0, copies.size()).boxed().toList(), copies::get, maxNodes);
    }

    /**
     * The fewest shards the busiest node can have, trying every choice of copies for the shards from {@code shard} on.
     */
    private static int fewestOnTheBusiestNode(List<List<String>> copies, int shard, Map<String, Integer> shardsPerNode) {
        if (shard == copies.size()) {
            return shardsPerNode.values().stream().mapToInt(Integer::intValue).max().orElse(0);
        }
        if (copies.get(shard).isEmpty()) {
            return fewestOnTheBusiestNode(copies, shard + 1, shardsPerNode);
        }
        int fewest = Integer.MAX_VALUE;
        for (String node : copies.get(shard)) {
            shardsPerNode.merge(node, 1, Integer::sum);
            fewest = Math.min(fewest, fewestOnTheBusiestNode(copies, shard + 1, shardsPerNode));
            shardsPerNode.merge(node, -1, Integer::sum);
        }
        return fewest;
    }
}
