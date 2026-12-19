/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

import org.elasticsearch.core.Nullable;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * What the plan above the source needs from it. These are the conditions each rule checks on its own today ({@code canRunPass}, the
 * checks for a sort, a limit, scores, tags or a time series), stated once so the planner can decide what the source can take.
 */
public interface ExecutionRequirements {
    /** Whether the plan above reads the doc ids, for a later field extraction, so the source must emit them. */
    boolean docIds();

    /** Whether the plan above reads scores, which a source that runs stages does not compute. */
    boolean scores();

    /** Whether the plan above needs the docs in index sort or score order, which a source that runs stages does not keep. */
    boolean ordered();

    /** The number of rows the plan above needs, if it stops early, so the source can stop once that many docs passed. */
    @Nullable
    Integer limit();
}
