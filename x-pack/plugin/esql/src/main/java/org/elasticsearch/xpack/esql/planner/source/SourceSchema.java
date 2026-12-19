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
 * The values a {@link SourcePlan} can read and the values it produces. It replaces the separate lists a source carries today (the
 * fields its residual reads, the carried columns, the computed columns) with one account of where each value comes from.
 */
public interface SourceSchema {
    /** Whether the source can load {@code attribute} for its docs the way a field extraction after it would. */
    boolean loadable(Attribute attribute);

    /** The fields the plan loads. */
    List<Attribute> loaded();

    /** The values the stages compute. */
    List<Attribute> computed();
}
