/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

import java.util.ArrayList;
import java.util.List;

/// Draws a random [Disruption] from a weighted set of [DisruptionKind]s, for tests that run a workload under randomly chosen faults.
///
/// Start from [#defaults()] to draw from every existing kind, or from an empty set to draw only from the kinds a test supports, and
/// [#add] kinds with weights that set how often each is drawn relative to the others:
///
/// ```java
/// final RandomDisruptions disruptions = new RandomDisruptions().add(DisruptionKinds.isolateNode(), 2)
///     .add(DisruptionKinds.slowClusterStateProcessing(), 1);
/// ```
public final class RandomDisruptions {

    private record WeightedKind(DisruptionKind kind, int weight) {}

    private final List<WeightedKind> kinds = new ArrayList<>();

    /// Every kind in [DisruptionKinds], drawn equally often.
    public static RandomDisruptions defaults() {
        return new RandomDisruptions().add(DisruptionKinds.networkPartition(), 1)
            .add(DisruptionKinds.networkBridge(), 1)
            .add(DisruptionKinds.isolateNode(), 1)
            .add(DisruptionKinds.slowClusterStateProcessing(), 1)
            .add(DisruptionKinds.blockMasterService(), 1)
            .add(DisruptionKinds.busyMasterService(), 1);
    }

    /// Adds a kind that is drawn with probability proportional to its weight among the kinds applicable to a context.
    public RandomDisruptions add(DisruptionKind kind, int weight) {
        if (weight <= 0) {
            throw new IllegalArgumentException("weight must be positive but was [" + weight + "]");
        }
        kinds.add(new WeightedKind(kind, weight));
        return this;
    }

    /// Creates a disruption of a random kind among those applicable to the context, without starting it.
    public Disruption next(DisruptionContext context) {
        final List<WeightedKind> applicable = kinds.stream().filter(k -> k.kind().isApplicable(context)).toList();
        if (applicable.isEmpty()) {
            throw new IllegalStateException("no disruption kind is applicable to the nodes " + context.nodes());
        }
        int target = context.random().nextInt(applicable.stream().mapToInt(WeightedKind::weight).sum());
        for (WeightedKind weightedKind : applicable) {
            target -= weightedKind.weight();
            if (target < 0) {
                return weightedKind.kind().create(context);
            }
        }
        throw new AssertionError("unreachable");
    }
}
