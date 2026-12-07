/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

/// A kind of [Disruption], such as a network partition or a node restart, from which [RandomDisruptions] draws. See [DisruptionKinds]
/// for the existing kinds.
///
/// Kinds are often lambdas, so any method added to this interface must have a default implementation.
@FunctionalInterface
public interface DisruptionKind {

    /// Creates a new disruption of this kind, without starting it. Only called if [#isApplicable] returns true for the context.
    Disruption create(DisruptionContext context);

    /// Whether this kind can disrupt the given context, for instance whether it has enough nodes to partition.
    default boolean isApplicable(DisruptionContext context) {
        return true;
    }
}
