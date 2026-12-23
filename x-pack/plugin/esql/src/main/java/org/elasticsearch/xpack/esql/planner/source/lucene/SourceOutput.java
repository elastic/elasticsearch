/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source.lucene;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.planner.source.lucene.SourcePlan.Selection;

import java.util.ArrayList;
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

    /**
     * What the plan above reads, in the order of the blocks of each page the source emits: the {@code Layout} of the plan above is
     * built from this list, so the order is part of the contract.
     */
    List<Attribute> output();

    /**
     * Pages of rows: the doc block first when the plan above reads the doc ids to extract more fields, then one block per column in
     * the order of {@code columns}. What #169888 and #168004 emit.
     */
    record Rows(Selection on, @Nullable Attribute docIds, List<Attribute> columns) implements SourceOutput {
        public Rows {
            columns = List.copyOf(columns);
        }

        @Override
        public List<Attribute> output() {
            if (docIds == null) {
                return columns;
            }
            List<Attribute> output = new ArrayList<>(columns.size() + 1);
            output.add(docIds);
            output.addAll(columns);
            return output;
        }
    }

    /**
     * The number of docs of {@code on}, without loading a value. What #168003 runs on {@code LuceneCountOperator}. With no filter the
     * count keeps the {@code Weight.count} shortcut. The page is the intermediate state of {@code COUNT(*)}: the count as a long, then
     * a boolean that is always true, saying the group exists, as {@code LuceneCountOperator} emits it.
     */
    record Count(Selection on, Attribute count, Attribute seen) implements SourceOutput {
        @Override
        public List<Attribute> columns() {
            return List.of();
        }

        @Override
        public List<Attribute> output() {
            return List.of(count, seen);
        }
    }

    /**
     * The docs of {@code on} fed to the aggregators the planner already builds for {@code aggregate}, as #168005 does. Its output is
     * the aggregation's own: the intermediate attributes when the mode emits partial results, the final ones otherwise, one block
     * each in that order, as the existing aggregation operators lay them out. The planner's rules on modes and parallel workers apply
     * unchanged.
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
