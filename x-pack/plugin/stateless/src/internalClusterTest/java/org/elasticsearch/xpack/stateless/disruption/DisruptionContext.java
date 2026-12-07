/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

import java.util.List;
import java.util.Random;

/// What a [DisruptionKind] may disrupt.
///
/// @param random the source of randomness for choosing and configuring the disruption, so that a seed reproduces it
/// @param nodes  the nodes that the disruption may target. A network partition only separates nodes in this list from each other,
///               and a disruption of a single node only picks one of them, which lets a test protect a node, such as a coordinating
///               node that it sends all its requests through, or target only nodes with some roles.
public record DisruptionContext(Random random, List<String> nodes) {
    public DisruptionContext {
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("a disruption needs at least one node to target");
        }
        nodes = List.copyOf(nodes);
    }
}
