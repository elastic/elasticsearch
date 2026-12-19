/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.planner.source.SourcePlan.Selection;

import java.util.List;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * What leaves the source, and how. The stages of a {@link SourcePlan} transform one batch at a time; an output may keep state across
 * batches, segments and shards, and owns finishing and draining. Keeping the two apart keeps the per-batch model simple and leaves
 * stateful reduction to the existing machinery.
 */
public sealed interface SourceOutput {
    /** The docs whose values leave the source. */
    Selection on();

    /** The values read on {@link #on()}: what must be loaded or computed for the docs that leave. */
    List<Attribute> columns();

    /** What the plan above reads. */
    List<Attribute> output();

    /**
     * Pages of rows holding {@code columns}, after the doc ids when {@link ExecutionRequirements#docIds()} says the plan above
     * extracts more fields. What #169888 and #168004 emit.
     */
    record Rows(Selection on, List<Attribute> columns) implements SourceOutput {
        @Override
        public List<Attribute> output() {
            return columns;
        }
    }

    /**
     * The number of docs of {@code on}, without loading a value. What #168003 runs on {@code LuceneCountOperator}. With no filter the
     * count keeps the {@code Weight.count} shortcut.
     */
    record Count(Selection on, Attribute count) implements SourceOutput {
        @Override
        public List<Attribute> columns() {
            return List.of();
        }

        @Override
        public List<Attribute> output() {
            return List.of(count);
        }
    }

    /**
     * The docs of {@code on} fed to the aggregators the planner already builds for {@code aggregate}, as #168005 does. Its output is
     * the aggregation's own: the intermediate attributes when the mode emits partial results, the final ones otherwise. The
     * planner's rules on modes and parallel workers apply unchanged.
     */
    record Aggregate(Selection on, AggregateExec aggregate) implements SourceOutput {
        @Override
        public List<Attribute> columns() {
            return List.copyOf(aggregate.references());
        }

        @Override
        public List<Attribute> output() {
            return aggregate.output();
        }
    }
}
