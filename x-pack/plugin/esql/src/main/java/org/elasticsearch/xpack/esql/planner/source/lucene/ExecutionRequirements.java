/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source.lucene;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.expression.Order;

import java.util.List;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * What the plan above the source needs from it. These are the conditions each rule checks on its own today ({@code canRunPass}, the
 * checks for a sort, a limit, scores, tags or a time series), stated once so the planner can decide what the source can take.
 *
 * @param reads    every attribute the plan above reads from the source, including the doc ids when it extracts more fields later
 *                 and {@code _score} when it reads scores. A source that runs stages computes no score, so reading one keeps the
 *                 stages out
 * @param ordering the order the plan above relies on
 * @param limit    the number of rows the plan above needs, if it stops early
 */
public record ExecutionRequirements(List<Attribute> reads, Ordering ordering, @Nullable Limit limit) {
    public ExecutionRequirements {
        reads = List.copyOf(reads);
    }

    /** The order in which the plan above needs the docs. A source that runs stages keeps only {@link None}. */
    public sealed interface Ordering {
        /** Any order. */
        record None() implements Ordering {}

        /** The index sort, which a time series source relies on. */
        record IndexSort() implements Ordering {}

        /** Best score first. */
        record Score() implements Ordering {}

        /** By the given sort keys, as a top-N source emits. */
        record Keys(List<Order> keys) implements Ordering {
            public Keys {
                keys = List.copyOf(keys);
            }
        }
    }

    /**
     * Stop once {@code rows} docs passed. {@code perDriver} when each driver may stop on its own, because an operator above still
     * applies the limit to all of them together; otherwise the limit is of the whole source.
     */
    public record Limit(int rows, boolean perDriver) {}
}
