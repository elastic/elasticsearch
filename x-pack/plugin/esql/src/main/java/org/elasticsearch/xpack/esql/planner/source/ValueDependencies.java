/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

import org.elasticsearch.xpack.esql.core.expression.Attribute;

import java.util.List;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * The dependency graph of the values of a {@link SourcePlan}. It is what lets the planner load a field once, compute a value once
 * and for as few docs as possible, and release a block as soon as nothing later reads it, instead of each rule rediscovering these
 * facts from the expressions it moves.
 */
public interface ValueDependencies {
    /** The stage that produces {@code value}, or {@code null} when the source loads it. */
    SourceStage producer(Attribute value);

    /** The stages that read {@code value}. Empty when only the output reads it. */
    List<SourceStage> consumers(Attribute value);

    /**
     * Whether {@code value} is still needed after {@code stage} has run: by a later stage or by the output. A runtime can release
     * its block once it is not. Whether this is worth tracking, rather than releasing every block at the end of a window, is an
     * open question of this design.
     */
    boolean neededAfter(Attribute value, SourceStage stage);
}
