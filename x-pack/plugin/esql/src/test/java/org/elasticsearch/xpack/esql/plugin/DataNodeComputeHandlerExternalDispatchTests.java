/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler.ExternalDispatchResolution;
import org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler.ExternalDispatchResolution.ResolvedExternalNode;
import org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler.ExternalDispatchResolution.UnresolvedExternalNode;
import org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler.ExternalNodeConnectionLookup;
import org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler.ExternalWalkSeed;
import org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler.ExternalWorkerRoute;
import org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler.ExternalWorkerTarget;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.elasticsearch.cluster.node.DiscoveryNodeRole.DATA_HOT_NODE_ROLE;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Dispatch-time resolution of external split assignments: an unreachable worker's
 * splits must land on a resolved worker instead of being dropped.
 */
public class DataNodeComputeHandlerExternalDispatchTests extends ESTestCase {

    public void testMissingNodeSplitsMoveOntoTheSurvivor() {
        List<ExternalSplit> all = splits(4);
        Map<String, List<ExternalSplit>> assignments = new LinkedHashMap<>();
        assignments.put("node-0", List.of(all.get(0), all.get(1)));
        assignments.put("node-1", List.of(all.get(2), all.get(3)));

        DiscoveryNode node0 = node("node-0");
        Transport.Connection connection0 = connection();
        Function<String, DiscoveryNode> nodes = id -> id.equals("node-0") ? node0 : null;
        ExternalNodeConnectionLookup connections = node -> {
            assertThat(node.getId(), equalTo("node-0"));
            return connection0;
        };

        ExternalDispatchResolution dispatched = dispatch(assignments, nodes, connections);

        assertThat(dispatched.unresolved(), empty());
        assertThat(dispatched.resolved(), hasSize(1));
        assertThat(dispatched.resolved().get(0).node(), equalTo(node0));
        assertThat(dispatched.resolved().get(0).connection(), equalTo(connection0));
        assertThat(dispatched.resolved().get(0).splits(), contains(all.toArray(ExternalSplit[]::new)));
    }

    public void testConnectionFailureSplitsMoveOntoTheSurvivor() {
        List<ExternalSplit> all = splits(4);
        Map<String, List<ExternalSplit>> assignments = new LinkedHashMap<>();
        assignments.put("node-0", List.of(all.get(0), all.get(1)));
        assignments.put("node-1", List.of(all.get(2), all.get(3)));

        DiscoveryNode node0 = node("node-0");
        DiscoveryNode node1 = node("node-1");
        Transport.Connection connection0 = connection();
        Map<String, DiscoveryNode> live = Map.of("node-0", node0, "node-1", node1);
        ExternalNodeConnectionLookup connections = node -> {
            if (node.getId().equals("node-1")) {
                throw new NodeNotConnectedException(node, "simulated: node unreachable at dispatch");
            }
            return connection0;
        };

        ExternalDispatchResolution dispatched = dispatch(assignments, live::get, connections);

        assertThat(dispatched.unresolved(), empty());
        assertThat(dispatched.resolved(), hasSize(1));
        assertThat(dispatched.resolved().get(0).node(), equalTo(node0));
        assertThat(dispatched.resolved().get(0).splits(), contains(all.toArray(ExternalSplit[]::new)));
    }

    public void testOrphansRoundRobinAcrossTwoSurvivors() {
        List<ExternalSplit> all = splits(4);
        Map<String, List<ExternalSplit>> assignments = new LinkedHashMap<>();
        assignments.put("node-0", List.of(all.get(0)));
        assignments.put("node-1", List.of(all.get(1), all.get(2)));
        assignments.put("node-2", List.of(all.get(3)));

        DiscoveryNode node0 = node("node-0");
        DiscoveryNode node2 = node("node-2");
        Transport.Connection connection0 = connection();
        Transport.Connection connection2 = connection();
        Function<String, DiscoveryNode> nodes = id -> switch (id) {
            case "node-0" -> node0;
            case "node-1" -> null;
            case "node-2" -> node2;
            default -> throw new AssertionError("unexpected node id: " + id);
        };
        ExternalNodeConnectionLookup connections = node -> node.getId().equals("node-0") ? connection0 : connection2;

        ExternalDispatchResolution dispatched = dispatch(assignments, nodes, connections);

        assertThat(dispatched.unresolved(), empty());
        assertThat(dispatched.resolved(), hasSize(2));
        Map<String, List<ExternalSplit>> byNode = byNodeId(dispatched);
        assertThat(byNode.get("node-0"), contains(all.get(0), all.get(1)));
        assertThat(byNode.get("node-2"), contains(all.get(3), all.get(2)));
        assertThat(allSplits(dispatched), containsInAnyOrder(all.toArray(ExternalSplit[]::new)));
    }

    public void testAllUnreachableLeavesAssignmentsUnresolved() {
        List<ExternalSplit> all = splits(2);
        Map<String, List<ExternalSplit>> assignments = new LinkedHashMap<>();
        assignments.put("node-0", List.of(all.get(0)));
        assignments.put("node-1", List.of(all.get(1)));

        ExternalDispatchResolution dispatched = dispatch(assignments, id -> null, node -> {
            throw new AssertionError("no node should be connected");
        });

        assertThat(dispatched.resolved(), empty());
        assertThat(dispatched.unresolved(), hasSize(2));
        assertThat(
            dispatched.unresolved().stream().flatMap(u -> u.splits().stream()).toList(),
            contains(all.toArray(ExternalSplit[]::new))
        );
    }

    public void testAllReachableLeavesAssignmentsUnchanged() {
        List<ExternalSplit> all = splits(3);
        Map<String, List<ExternalSplit>> assignments = new LinkedHashMap<>();
        assignments.put("node-0", List.of(all.get(0)));
        assignments.put("node-1", List.of(all.get(1), all.get(2)));

        DiscoveryNode node0 = node("node-0");
        DiscoveryNode node1 = node("node-1");
        Transport.Connection connection0 = connection();
        Transport.Connection connection1 = connection();
        Function<String, DiscoveryNode> nodes = id -> id.equals("node-0") ? node0 : node1;
        ExternalNodeConnectionLookup connections = node -> node.getId().equals("node-0") ? connection0 : connection1;

        ExternalDispatchResolution dispatched = dispatch(assignments, nodes, connections);

        assertThat(dispatched.unresolved(), empty());
        assertThat(dispatched.resolved(), hasSize(2));
        Map<String, List<ExternalSplit>> byNode = byNodeId(dispatched);
        assertThat(byNode.get("node-0"), contains(all.get(0)));
        assertThat(byNode.get("node-1"), contains(all.get(1), all.get(2)));
    }

    public void testEmptyAssignmentWithPagedListingIsNotDropped() {
        Map<String, List<ExternalSplit>> assignments = new LinkedHashMap<>();
        assignments.put("node-0", List.of());
        DiscoveryNode node0 = node("node-0");
        Transport.Connection connection0 = connection();
        ExternalDispatchResolution before = DataNodeComputeHandler.resolveExternalAssignments(
            assignments,
            id -> node0,
            node -> connection0
        );
        ExternalDispatchResolution after = DataNodeComputeHandler.reassignUnreachableSplits(before, false, false);
        assertThat("without a continuation the empty target is not sent", after.resolved(), empty());
        ExternalDispatchResolution kept = DataNodeComputeHandler.reassignUnreachableSplits(before, true, false);
        assertThat(kept.resolved(), hasSize(1));
        assertThat(kept.resolved().get(0).node(), equalTo(node0));
        assertThat(kept.resolved().get(0).splits(), empty());
        assertThat(
            "a non-paged empty target stays dropped",
            DataNodeComputeHandler.reassignUnreachableSplits(before, false, false).resolved(),
            empty()
        );
        assertThat(
            "dynamic split source retains empty resolved workers so every node pulls",
            DataNodeComputeHandler.reassignUnreachableSplits(before, false, true).resolved(),
            hasSize(1)
        );
    }

    public void testEmptyLiveAssignmentAbsorbsOrphansFromUnreachableNode() {
        List<ExternalSplit> all = splits(2);
        Map<String, List<ExternalSplit>> assignments = new LinkedHashMap<>();
        assignments.put("node-0", List.of());
        assignments.put("node-1", List.of(all.get(0), all.get(1)));

        DiscoveryNode node0 = node("node-0");
        Function<String, DiscoveryNode> nodes = id -> switch (id) {
            case "node-0" -> node0;
            case "node-1" -> node(id);
            default -> throw new AssertionError("unexpected node id: " + id);
        };
        ExternalNodeConnectionLookup connections = node -> {
            if (node.getId().equals("node-1")) {
                throw new NodeNotConnectedException(node, "simulated: node unreachable at dispatch");
            }
            return connection();
        };

        ExternalDispatchResolution dispatched = dispatch(assignments, nodes, connections);

        assertThat(dispatched.unresolved(), empty());
        assertThat(dispatched.resolved(), hasSize(1));
        assertThat(dispatched.resolved().get(0).node(), equalTo(node0));
        assertThat(dispatched.resolved().get(0).splits(), contains(all.toArray(ExternalSplit[]::new)));
    }

    /**
     * With no worker resolved, each assignment becomes a walk of its own, with an empty route and its node's failure, which the walk
     * reports if no worker takes the splits.
     */
    public void testNoWorkerAtDispatchGivesOneWalkPerAssignment() {
        NodeNotConnectedException first = new NodeNotConnectedException(node("node-0"), "first");
        NodeNotConnectedException second = new NodeNotConnectedException(node("node-1"), "second");
        List<ExternalSplit> firstSplits = splits(2);
        List<ExternalSplit> secondSplits = splits(1);

        List<ExternalWalkSeed> seeds = DataNodeComputeHandler.externalWalkSeeds(
            new ExternalDispatchResolution(
                List.of(),
                List.of(
                    new UnresolvedExternalNode("node-0", firstSplits, first),
                    new UnresolvedExternalNode("node-1", secondSplits, second)
                )
            )
        );

        assertThat(seeds, hasSize(2));
        assertThat(seeds.get(0).splits(), sameInstance(firstSplits));
        assertThat(seeds.get(0).workers(), empty());
        assertThat(seeds.get(0).cause(), sameInstance(first));
        assertThat(seeds.get(1).splits(), sameInstance(secondSplits));
        assertThat(seeds.get(1).workers(), empty());
        assertThat(seeds.get(1).cause(), sameInstance(second));
    }

    /**
     * Each walk starts on its own worker and then goes on through the others in resolved order, wrapping around, so concurrent
     * walks do not all hand their splits to the same worker. It visits each worker once. The walks read one list of workers, so
     * that a dispatch does not copy it once per walk.
     */
    public void testRouteStartsAfterTheTargetAndVisitsEachWorkerOnce() {
        int count = between(1, 5);
        List<ResolvedExternalNode> resolved = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            resolved.add(new ResolvedExternalNode(node("node-" + i), connection(), splits(1)));
        }
        List<ExternalWalkSeed> seeds = DataNodeComputeHandler.externalWalkSeeds(new ExternalDispatchResolution(resolved, List.of()));

        assertThat(seeds, hasSize(count));
        for (int walk = 0; walk < count; walk++) {
            ExternalWalkSeed seed = seeds.get(walk);
            assertThat(seed.splits(), sameInstance(resolved.get(walk).splits()));
            assertNull(seed.cause());
            assertThat(seed.workers(), sameInstance(seeds.get(0).workers()));
            ExternalWorkerRoute route = new ExternalWorkerRoute(seed.workers(), seed.first());
            for (int hop = 0; hop < count; hop++) {
                assertTrue(route.hasNext(Set.of()));
                ExternalWorkerTarget target = route.next(Set.of());
                ResolvedExternalNode expected = resolved.get((walk + hop) % count);
                assertThat(target.node(), sameInstance(expected.node()));
                assertThat(target.connection(), sameInstance(expected.connection()));
            }
            assertFalse(route.hasNext(Set.of()));
            assertNull(route.next(Set.of()));

            // an extension goes after the workers of the dispatch, wherever the route started, and adds none of them again
            TransportVersion planned = TransportVersion.current();
            List<DiscoveryNode> candidates = new ArrayList<>(resolved.stream().map(ResolvedExternalNode::node).toList());
            DiscoveryNode fresh = node("fresh");
            candidates.add(fresh);
            assertThat(route.extend(candidates, node -> connection(planned), planned, Set.of(), walk), equalTo(1));
            assertThat(route.next(Set.of()).node(), sameInstance(fresh));
            assertNull(route.next(Set.of()));
        }
    }

    /**
     * An extension adds the candidates the route has not had, in node-id order rotated by the walk's position. Left out: a node
     * already in the route, one whose connection cannot be looked up and one whose connection is below the version the splits were
     * shaped for. A node restarted under its id has a new ephemeral id and is added. A node whose lookup failed is tried again by
     * the next extension.
     */
    public void testRouteIsExtendedByWorkersItHasNotHad() {
        TransportVersion planned = TransportVersion.current();
        DiscoveryNode had = node("node-a");
        DiscoveryNode restarted = DiscoveryNodeUtils.builder("node-a").name("node-a").roles(Set.of(DATA_HOT_NODE_ROLE)).build();
        DiscoveryNode fresh = node("node-b");
        DiscoveryNode older = node("node-c");
        DiscoveryNode unreachable = node("node-d");
        Set<DiscoveryNode> unreachableNow = new HashSet<>(Set.of(unreachable));
        ExternalNodeConnectionLookup connections = node -> {
            if (unreachableNow.contains(node)) {
                throw new NodeNotConnectedException(node, "gone");
            }
            return connection(node == older ? TransportVersionUtils.getPreviousVersion(planned) : planned);
        };
        ExternalWorkerRoute route = new ExternalWorkerRoute(List.of(new ExternalWorkerTarget(had, connection(planned))), 0);
        assertThat(route.next(Set.of()).node(), sameInstance(had));
        assertFalse(route.hasNext(Set.of()));

        assertThat(route.extend(List.of(unreachable, older, fresh, had, restarted), connections, planned, Set.of(), 1), equalTo(2));
        // in id order, node-a (had), node-a (restarted), node-b, node-c, node-d, rotated by one
        assertThat(route.next(Set.of()).node(), sameInstance(restarted));
        assertThat(route.next(Set.of()).node(), sameInstance(fresh));
        assertFalse(route.hasNext(Set.of()));

        assertThat(route.extend(List.of(unreachable, older, fresh, had, restarted), connections, planned, Set.of(), 0), equalTo(0));
        unreachableNow.clear();
        assertThat(route.extend(List.of(unreachable, older, fresh, had, restarted), connections, planned, Set.of(), 0), equalTo(1));
        assertThat(route.next(Set.of()).node(), sameInstance(unreachable));
        assertNull(route.next(Set.of()));
        assertThat(route.size(), equalTo(4));
    }

    /**
     * A worker that refused an open of the dispatch is skipped by every walk of it: where it already is in a route, and when a route
     * is extended. The set is read at each step, so a refusal recorded by another walk counts from then on.
     */
    public void testRouteSkipsRefusers() {
        TransportVersion planned = TransportVersion.current();
        DiscoveryNode a = node("node-a");
        DiscoveryNode b = node("node-b");
        DiscoveryNode c = node("node-c");
        DiscoveryNode d = node("node-d");
        Set<String> refusers = new HashSet<>();
        ExternalWorkerRoute route = new ExternalWorkerRoute(
            List.of(new ExternalWorkerTarget(a, connection(planned)), new ExternalWorkerTarget(b, connection(planned))),
            0
        );
        refusers.add(a.getEphemeralId());
        assertTrue(route.hasNext(refusers));
        assertThat(route.next(refusers).node(), sameInstance(b));
        assertFalse(route.hasNext(refusers));

        refusers.add(c.getEphemeralId());
        assertThat(route.extend(List.of(a, b, c, d), node -> connection(planned), planned, refusers, 0), equalTo(1));
        assertThat(route.next(refusers).node(), sameInstance(d));
        assertNull(route.next(refusers));
    }

    /**
     * A scan placed on the coordinator is never moved elsewhere. Only the assignments with splits count: a strategy can list other
     * nodes with none.
     */
    public void testRouteOfACoordinatorPlacedScanIsNotExtended() {
        Map<String, List<ExternalSplit>> assignments = new LinkedHashMap<>();
        assignments.put("local", splits(2));
        assertTrue(DataNodeComputeHandler.assignedToLocalNodeAlone(assignments, "local"));
        assignments.put("other", List.of());
        assertTrue(DataNodeComputeHandler.assignedToLocalNodeAlone(assignments, "local"));
        assignments.put("other", splits(1));
        assertFalse(DataNodeComputeHandler.assignedToLocalNodeAlone(assignments, "local"));
        assertFalse(DataNodeComputeHandler.assignedToLocalNodeAlone(Map.of("other", splits(1)), "local"));
        assertTrue(
            "a paged listing with no splits yet",
            DataNodeComputeHandler.assignedToLocalNodeAlone(Map.of("local", List.of()), "local")
        );
    }

    public void testEmptyAssignmentWithNoOrphansIsDropped() {
        List<ExternalSplit> all = splits(1);
        Map<String, List<ExternalSplit>> assignments = new LinkedHashMap<>();
        assignments.put("node-empty", List.of());
        assignments.put("node-0", List.of(all.get(0)));

        DiscoveryNode node0 = node("node-0");
        Transport.Connection connection0 = connection();

        ExternalDispatchResolution dispatched = dispatch(assignments, id -> id.equals("node-0") ? node0 : node(id), node -> connection0);

        assertThat(dispatched.unresolved(), empty());
        assertThat(dispatched.resolved(), hasSize(1));
        assertThat(dispatched.resolved().get(0).splits(), contains(all.get(0)));
    }

    private static ExternalDispatchResolution dispatch(
        Map<String, List<ExternalSplit>> assignments,
        Function<String, DiscoveryNode> nodes,
        ExternalNodeConnectionLookup connections
    ) {
        return DataNodeComputeHandler.reassignUnreachableSplits(
            DataNodeComputeHandler.resolveExternalAssignments(assignments, nodes, connections),
            false,
            false
        );
    }

    private static Map<String, List<ExternalSplit>> byNodeId(ExternalDispatchResolution resolution) {
        Map<String, List<ExternalSplit>> byNode = new HashMap<>();
        for (ResolvedExternalNode resolved : resolution.resolved()) {
            byNode.put(resolved.node().getId(), resolved.splits());
        }
        return byNode;
    }

    private static List<ExternalSplit> allSplits(ExternalDispatchResolution resolution) {
        return resolution.resolved().stream().flatMap(r -> r.splits().stream()).collect(Collectors.toList());
    }

    private static List<ExternalSplit> splits(int count) {
        List<ExternalSplit> splits = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            splits.add(
                new FileSplit("parquet", StoragePath.of("s3://bucket/file" + i + ".parquet"), 0, 1024, "parquet", Map.of(), Map.of())
            );
        }
        return splits;
    }

    private static DiscoveryNode node(String id) {
        return DiscoveryNodeUtils.builder(id).name(id).roles(Set.of(DATA_HOT_NODE_ROLE)).build();
    }

    /**
     * Identity token only: {@link Transport.Connection} is a large interface and these tests
     * never send on it.
     */
    private static Transport.Connection connection() {
        return mock(Transport.Connection.class);
    }

    /** As {@link #connection()}, for a route that reads the transport version of the connection. */
    private static Transport.Connection connection(TransportVersion version) {
        Transport.Connection connection = connection();
        when(connection.getTransportVersion()).thenReturn(version);
        return connection;
    }
}
